# KFP 008 · 从假设到反例，再到可修订的认知

实验性嵌入式 Go API。承接 [Evidence 与 Snapshot](004-evidence-snapshots.md)、[Dependency](006-dependency.md) 和 [Branch](007-branch-changeset.md)。

假设 Agent 在订单和收据两个源里发现，订单状态为 paid 时，对应的收据状态总是 yes。我们希望知道它看过哪些样本，是否主动找过反例，如果一张收据被补录，旧报告还能否解释。

## 1. 三个不同的对象

| 对象 | 固定的内容 | 变化时的处理 |
| --- | --- | --- |
| Hypothesis | 主体源、算子、语义版本、参数字节 | 改变命题或解码语义需要新假设 |
| Verification | 发现集和验证集各自的四类计数、覆盖情况、当前状态 | 每次修订撤销旧样本贡献，再计入新贡献 |
| Belief | 假设、策略、特定快照、各样本判断及读取来源、父版本 | 返回新的不可变版本，旧判断保留原证据 |

假设 ID 不含快照，便于长期检验同一个命题。证明指纹标识当前依据，认知版本 ID 同时标识快照和演进路径。不同历史到达相同结论时，三者不必同时变化。

## 2. 先冻结命题，再寻找反例

主源的每个逻辑键定义一个样本，其他源用相同键对齐。同一键的所有来源和后续版本固定在同一个分区。ValidationKey 通过带版本前缀的 SHA-256 选出约四分之一的键，实际数量取决于数据。Explore 只把发现集样本交给提议者，不向它提供留出样本的负载。

首个内置算子处理分类属性上的全称条件命题。调用方提供把不同源的负载映射到属性的确定性解码器。发现过程以主源每个属性值为条件，逐行求其共同出现属性的交集。出现一次不一致或缺失就淘汰该候选。候选还需要达到最小出现次数，且结论列在其他样本中能观察到不同取值，以过滤常量列。按发现集支持数和规范参数字节排序，先截取预算再做验证。被推翻的候选也返回给 Agent。

验证扫描固定命题所定义的全部样本。已知前件不成立时，算子不读取后件，后件变化不会触发该样本重验。前件成立时，明确的后件不匹配才算反例。

| 逐样本判断 | 含义 |
| --- | --- |
| Supports | 前件成立，后件符合预期 |
| Contradicts | 前件成立，观察到了明确不符的后件 |
| Outside | 已知前件不成立，不计入支持数 |
| Unknown | 缺少必要记录或属性，无法判断 |

缺失记录的读取地址也会被记录。解码出错、未知源和不可用的归档证据会返回错误，不当作业务未知。规则优先级如下。

1. 任意分区有明确反例，状态为 Refuted。其他位置的空缺不影响这个反例。
2. 没有反例，主源和实际读取的来源均声明完整，没有 Unknown，且两个分区分别达到正数门槛，状态为 Supported。
3. 其余情况为 Inconclusive，包括空集、样本不足、覆盖缺口和验证集没有命中前件。

Supported 仅表示当前选择范围、样本及规则下有支持。它不能证明因果、真实业务名称、未来成立的概率或跨数据集适用性。留出分区防止内置发现器直接查看验证样本。重复调参、相关实体、时间泄漏和多重检验仍须由上层实验设计处理。时序研究应按可用时间另行划定证据边界。

## 3. 嵌入式调用

以下示例假定 db 是已有的单机归档，snap 和 revised 均已在同一归档中封存，原始负载为字符串属性组成的 JSON 对象。

```go
miner := belief.Miner{
    Revision: "attributes/v1",
    Decode: func(source string, data []byte) (map[string]string, error) {
        var attrs map[string]string
        err := json.Unmarshal(data, &attrs)
        return attrs, err
    },
}
policy := belief.Policy{MinDiscovery: 10, MinValidation: 5}
findings, err := miner.Investigate(ctx, db, snap, "orders", policy, 8)
if err != nil { return err }

for _, finding := range findings {
    b := finding.Belief
    fmt.Println(finding.Proposal.Rule, b.Verification())
    for _, example := range b.Counterexamples(3) {
        fmt.Println(example.Key, example.Pins)
    }
    updated, impact, err := b.Advance(ctx, revised)
    if err != nil { return err }
    fmt.Println(updated.ID(), impact.Checked, impact.Reused)
}
```

先核实各源使用同一业务实体键。相同的数值 ID 不能自行证明跨系统实体相同。对异构键、时间窗口或多行聚合，应由适配器构造带版本的对齐样本。控制解码器输出的属性范围，避免在高基数标识符、长文本或隐私字段上任意配对。

### 自定义提议者与验证器

Agent 可以通过 Explore 在发现集上组织候选，也可以显式提交自己的 Hypothesis 给 Verify。后者允许外部提议，不保证该提议者此前没有观察验证集。Program.Compile 由宿主注册，校验参数并返回确定性的 Check。内核只接受声明式参数，不执行 Agent 提供的任意代码。

Check 通过 Case.Payload 读取当前样本的对齐来源。至少读取一次，每次读到缺失记录都会使该样本降为 Unknown。不能依赖时钟、网络或未登记的可变状态。修改判断或解码语义时更换 Revision。切换策略需重新 Verify。当前统一的反例优先规则面向全称命题，不适用于“通常成立”一类统计命题。

## 4. 修订与归档

Advance 通过 Snapshot.Diff 找出新增、撤回、替换和覆盖变化。样本级读取集来自 dependency.Graph.Observe。一次修订中多个源修改同一键最多重验一次。

- 新样本进入验证，主源撤回时从原分区扣除贡献。
- 内容变化仅触达主源对应样本或实际读过该来源的样本。未知记录被补录时也能触发。
- 同内容新版本直接重绑证据。覆盖变化重新判断状态，无需重新执行业务判断。
- 每个来源的实际使用次数随样本增减。最后一个读取该源的样本离开后，该来源的覆盖缺口不再阻塞结论。
- 已经提出的假设不会在遭到反驳后被自动改写。需要探索新解释时显式再次调用 Discover 或 Investigate。

归档前缀为 kf:belief:v1:，沿用现有版本记录、WAL 和 LSM。初次写完整记录，随后写重验样本和撤回键，每 32 次推进设一次完整检查点。打开任一版本最多读取 32 份认知记录和该版本引用的证据快照。恢复时重新计数并验证读取地址，不执行 Check。Previous 可回溯旧结论，旧快照和历史记录都需要保留。将返回的 ID 持久保存，当前没有可变的全局最新认知指针。

增量收益限于业务重验、统计更新和认知记录写入。快照差分仍遍历清单，改变样本时会复制内存映射，恢复时会打开完整快照。发现器的交集状态随前件基数和字段宽度增长。多个候选分别验证，预算只限制验证数量。

## 5. 下游依赖与分支审核

Project(alias) 给依赖图暴露 hypothesis、state、verification、proof、revision 五个投影字段。反驳全称命题只需要一个反例，选键序最小的反例作为充分依据。修复另一个反例会改变统计和版本，结论和当前反驳证明仍可复用。若选中的反例被修正，需要换用其他反例或重新判断状态。非反驳状态的证明覆盖全部样本及其已读版本。

Stage(ctx, agentBranch, actor, key) 生成待审核的 branch.Plan，记录验证回执和依赖地址。Apply 后可通过目标分支 Preview 试算。Stage 允许登记三种状态，登记 Refuted 表示保留失败的实验。FromBranch 重新打开底层认知记录，校验快照、假设、状态及证明指纹。对外部手工写入的字段，应核实回执后再使用。

分支和认知必须使用同一可信归档及同一快照。旧分支保留旧结论。修订后的认知可以发布到绑定新快照的分支，不能直接写进旧快照分支。当前不运行常驻 Agent、远程模型或自动合入服务。

## 6. 复验

```sh
go test ./belief -run TestAgentBranchAndRecovery -v
go test ./belief -run 'TestIncrementalLedgerAgainstFullVerification|TestRefutationProofCutoff'
go test -race ./belief ./branch ./dependency ./evidence ./profile ./service
```

嵌入式测试使用 64 个合成样本。发现集有 47 条支持和 1 条不适用，验证集有 15 条支持和 1 条反例。纠正后重验 1 条，复用 63 条。原分支重启后仍能读取反例。另有固定随机种子的 128 轮增删改、覆盖变化及检查点恢复，每轮对照全量重验的样本判断、计数、来源使用情况和证明指纹。
