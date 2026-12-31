# 在同一份证据上分叉探索

把一个问题放在固定的 claim key 下，例如“标题提到某主题时，文件发生了什么变化”。基线保存第一次解释。两个 Agent 可以各自 Fork，一个只统计新建，另一个只统计修改。原始数据与基线都保持不变。

## 调用顺序

1. 用 `branch.Create(ctx, archive, name, actor, dependency.Input{Snapshot: snapshot})` 建立基线。整个过程使用同一归档命名空间，例如 `w.Archive()`。
2. 用 `semantic.Experiment{Schema: schema, Rule: finding.Rule, Policy: policy}` 接住发现阶段的假设。`Stage(ctx, archive, head, actor, key)` 返回计划、判断和错误。它会归档验证结果，只有 `plan.Apply(ctx)` 成功才移动分支头。保存返回的新头。
3. 从同一个头分别调用 `Fork(ctx, name)`。每个分支调用 `semantic.OpenExperiment(ctx, archive, fork, key)` 取回独立的 schema 和判断。编辑取回的 schema 或规则，再在该分支执行 Stage 和 Apply。即使规则已经有反例，仍会验证并保留失败结果。
4. 用 `left.Compare(right)` 查看 `Changes`，用两边的 `Explain(change.Key)` 追溯具体证据。只允许同一快照和同一主数据源。缺字段是 unknown，前提不成立是 outside，二者都不算反例。
5. 用 `main.Preview(ctx, selected, actor)` 检查合并影响。两个分支对同一个问题交出不同答案时，会出现写冲突。用 `PreviewWith` 显式选边并重新检查。历史版本可用 `branch.Checkout(ctx, archive, commitID)` 取回。

可执行示例见 [实验测试](../workplace/experiment_test.go)。分叉固定了证据，改变的是解释。新数据到来时可在新快照复验各分支。比较结果不自动选赢家，反复根据验证集调整规则后，还需独立新数据验证。

## 在下一份快照复验

在 `Index.Explore` 的更新回调中，按本轮判断的 `SnapshotID()` 打开带覆盖信息的证据快照，为它建立新基线，再给旧分支各自 Fork 一个新目标。回调负责选择快照的先后顺序，内核不猜测数据源位置的时间含义。

```go
plan, finding, err := semantic.ReplayExperiment(ctx, archive, oldFork, newFork, actor, key)
if err != nil {
    return err
}
// 先查看 finding.Impact.Changes 和 plan.Conflicts，再决定是否发布。
updated, err := plan.Apply(ctx)
if err != nil {
    return err
}
```

源与目标必须在同一归档内，且快照范围与数据源集合一致。复验继承源分支的 schema、规则和阈值。若目标已有同名判断或删除标记，复验返回冲突。预览会归档新判断，但不会移动分支头。发布后可从新判断的 `Previous(ctx)` 追溯旧判断。跨快照延续的是判断历史，各分支提交仍属于各自的快照。

## 真实数据复现

在项目根目录运行，替换 KF_GIT_REPO 即可换仓库。只读本地历史，数据库写入测试临时目录。

```sh
KF_GIT_EXPLORE=1 KF_GIT_INFER=branches KF_GIT_REPO="$PWD" \
  go test -race -count=1 -v ./workplace -run '^TestExploreGitHistory$'
```

测试先在首批记录分叉，随后对新增数据增量复验，并逐条与全量重算核对。测试使用自动提取的第一条跟踪规则，分别要求匹配路径的同一文件状态为 A 或 M。两分支均可命中同一提交中的不同文件。下面是本次运行的支持数和反例数，包含发现集和验证集。

| 仓库 | 非合并提交 | 前提与目标 | 新建分支 | 修改分支 | 判断不同 |
| --- | ---: | --- | ---: | ---: | ---: |
| KairosFlux | 715 | storage 与 Go 文件 | 23 / 25 | 44 / 4 | 29 |
| Kairos | 53 | 任务与 Swift 文件 | 2 / 13 | 15 / 0 | 13 |

例如 KairosFlux 的 0190b9a 只修改了 storage/memtable.go。它反驳“必然新建”，支持“发生修改”。修改分支在验证集 16 条中全部命中，但发现集中仍有 4 条反例，因此严格规则依旧被推翻。

复验时，KairosFlux 每个分支复用 200 条、检查新增 515 条，Kairos 每个分支复用 35 条、检查新增 18 条。四次增量结果的逐条判断、统计与证明摘要均与全量验证一致。这里的复用指免于重新执行规则，归档恢复和快照核验仍有读取成本。

## 只看本轮有变化的分歧

`belief.CompareReplays(ctx, oldA, oldB, newA, newB)` 要求新判断分别直接继承对应的旧判断，且两分支在每一轮共享同一快照。它比较两轮的逐条判断，列出新增、反转、收敛或撤回的分歧。两边一直相同或分歧一直没变的记录不返回。复验会在内存中保留相对父版本判定发生变化的记录键。比较时按键归并两个分支的变化列表，无需重读原文或遍历全部判断。打开增量版本时，内核在恢复归档的过程中重建这一列表，无需迁移已有数据。每 32 轮写一次完整检查点，重新打开检查点时缺少父版本增量，比较会回退到扫描判断表。

用 `change.After.Opposed()` 筛选一方支持、另一方有反例的记录。用 `Explain(change.Key)` 查看双方证据。空值表示该轮没有此记录，unknown 表示信息不足，outside 表示前提不成立。分歧消失也可能因为记录被移除，不能据此推断旧判断成立。

两仓复验后，KairosFlux 的 29 条分歧中有 7 条是本轮新增，其中 1 条只支持新建、6 条只支持修改。Kairos 的 13 条分歧均已存在，新增为零。对新增批次单独用 Git diff-tree 核对，结果一致。这些数字描述具体样本，不能证明因果关系。

在 10,000 条模拟记录中只改变一条，Apple M5 Pro 本机单次基准结果为增量比较约 1.55 微秒，全表比较约 613 微秒。该基准只测已载入内存的分歧比较，未计入读取快照、归档重建和执行复验的时间。两个真实仓库重新打开归档后与即时比较的分歧列表逐条一致。

```sh
go test ./belief -run '^TestReplayIndexRecovery$' -bench '^BenchmarkCompareReplays$' -benchtime=300ms
```

## 多个分支共用一次补证

用 `semantic.PlanExperimentRefresh(ctx, archive, heads, key, budget)` 汇总同一快照、同一问题在各分支缺少的观察。每个分支用自己的 schema 解读原文；同一份归档判断的多个别名只计一次。按数据源和记录键合并请求，优先返回能帮助最多不同判断的记录。预算限制返回的记录数，收集时仍需检查所有分支的未知项。

内核返回包含版本凭据和所需字段的请求。由适配器获取真实数据并核对版本后写入，缺少凭据时不能直接假定记录仍不存在。新快照复验后再次规划，已解决的请求自动消失。判断为反例的记录不会因为不符合预期而被列作缺失。

```sh
KF_GIT_EXPLORE=1 KF_GIT_INFER=branch-refresh KF_GIT_REPO="$PWD" \
  go test -race -count=1 -v ./workplace -run '^TestExploreGitHistory$'
```

用真实提交模拟状态字段延迟到达。首批记录保留文件路径，暂时隐藏文件状态，再只为分支请求的记录恢复 Git 原始状态。下表只统计补齐的记录，支持数在前、反例数在后。

| 仓库 | 两分支未知项合计 | 合并后的补证记录 | 新建分支 | 修改分支 |
| --- | ---: | ---: | ---: | ---: |
| KairosFlux | 66 | 33 | 14 / 19 | 30 / 3 |
| Kairos | 30 | 15 | 2 / 13 | 15 / 0 |

复验后两个分支的待补证请求均为空。测试仅写入临时数据库，延迟是人为模拟的，文件状态取自本地历史。

## 合并前审查两种解释

当两个分支改写了同一个问题时，调用 `semantic.ReviewExperimentConflict(ctx, archive, target, source, key, 2)`。如果分支附带自定义依赖规则，在末尾传入检出历史版本所需的规则。该操作只读，要求两边都有可验证的判断且存在同名写冲突。

- `review.Groups` 按共同祖先、目标分支、来源分支的逐条判定组合分组。每组提供总数、验证集数量和按键排序的样本。末尾的数字是每组样本上限，填 0 只看统计。统计会遍历整个主数据源。
- `review.Target.Explain(key)` 和 `review.Source.Explain(key)` 可查看同一样本的原始证据。共同祖先尚无该问题时，`review.Base` 为空。它与已有判断缺字段导致的 unknown 含义不同。
- 同时检查两边都改变了祖先判断的记录。例如祖先判为支持、两个分支都判为反例时，普通的双边差异不会列出它。审查结果不会替人选边，需对相同分支版本显式调用 `PreviewWith` 并检查剩余冲突。

实测 KairosFlux 首批 200 条记录有 22 条明确对立，扩展到 715 条后有 29 条。Kairos 模拟状态延迟时，首批 35 条中两侧判定差异为零，但有 15 条双方都缺证据。补齐状态并导入后续记录后，53 条中有 13 条明确对立。因此仅凭双边差异为零就自动合并，可能掩盖缺失数据。

### 查看一条分歧的具体证据

调用 `detail, err := review.Explain(caseKey)` 可对照 `detail.Base`、`detail.Target`、`detail.Source`。传入的是数据记录键，例如提交哈希。解释使用审查当时的证据和各自的 schema，即使分支已经继续前进，也不会用当前数据重写旧判断。

- `If` 和 `Then` 分别给出预期值、抽取规则以及实际观察。前提为假或缺失时，`Then` 为空。判断已经走到后件却缺少数据时，`Then` 存在且 `Then.Observed` 为空。核对 `Witness.Missing` 可进一步区分源记录缺失与记录中字段不可用。
- 对有条件的对象数组，`Then.Observed.Condition` 可定位同一元素的下标、条件值及匹配情况。文本片段可能含原始内容，展示前需遵守数据访问权限。样本仅作解释，判断不存在匹配项仍需检查完整的固定版本。
- 本机核对了 KairosFlux 的 0aa8aaf 和 1e6f8d3，分别定位到新建的 storage/zstorage/bloom.go 与修改的 storage/engine.go。Kairos 的 0b2f425 定位到修改的 Sources/Completion.swift。三次抽查均与 Git 文件状态一致。

### 批量解释分歧

使用 `review.ExplainCases(ctx, keys)` 批量检查多条分歧，每个版本的 schema 在批次内编译一次。输出沿用输入顺序，重复键有独立结果。遇到不存在的键或取消请求时整批返回错误。记录之间会清空取样状态，避免上一条已知值出现在下一条缺失字段中。调用方可分批控制内存，所有返回的解释都可能带原文片段。

实测 KairosFlux 初始 22 条、复验后 29 条以及 Kairos 复验后 13 条分歧的批量解释，逐项与单条调用一致。在隔离副本中用 Go testing.Benchmark 测量 KairosFlux 复验后的 29 条记录，单条循环约 10.20 毫秒，批量约 5.69 毫秒，每轮分配约 13.23 MB 和 2.48 MB。仅测已经打开的审查对象，不包含创建分支或加载归档。

## 从历史判断分叉复验

用 ReviewExperimentConflict 打开同一问题的两侧及共同祖先，或用 PreviewExperimentMerge 取得替换前后的两种解释。调用 `r, err := review.Recheck(ctx, next)` 在同一归档的新证据上分别复验，不移动命名分支。依赖额外分支前提的判断不能直接迁移。

`r.ForkReplay(ctx, 2, next)` 从两轮前的判断重新出发。0 表示当前轮。新快照须与选中父快照不同，可以等于原路径的终点。用 Revisions 比较版本，用 Groups 比较逐条判定组合，用 ExplainCasesAt 查指定轮次的证据。历史记录不在某一轮时，查询该轮报错，不能据此推断是反例。PlanRefresh 按当前缺失观测合并补证请求，仍需上层采集。历史回查要求保留沿途归档。

在本地 Git 历史上运行 `KF_GIT_EXPLORE=1 KF_GIT_REPO=/path/to/repo KF_GIT_INFER=branch-refresh go test -count=1 -v ./workplace -run '^TestExploreGitHistory$'`。该测试使用隔离数据库，模拟状态延迟和一次空采集，比较直接复验与跨轮分叉的版本、分歧和待办。测试只读取提交记录及文件变更，不执行目标仓库代码。

## 保存复验路径并恢复

调用 `id, err := r.SaveCheckpoint(ctx, archive)` 保存两侧和可选共同祖先的判断版本、快照标识及动态 schema。保存前会在目标归档重新打开这些引用。检查点不复制证据，须保留相应快照和判断历史。

重启后用 `review, err := semantic.OpenReplayCheckpoint(ctx, archive, id, 2)` 只读恢复比较，每组最多抽取两条。可直接用 review.Explain 查证据、review.PlanRefresh 重建补证计划。若需要在旧路径上重新试验，用可写归档打开后调用 review.ForkReplay。只需向前复验时，用 `semantic.ResumeExperimentReplay(ctx, archive, id, next)` 跳过原快照分组。以上操作均不移动命名分支头。回溯到更早轮次还需要沿途父版本存在。

## 逐项核对补证结果

探索时用 `review.PlanDiscoveryRefresh(ctx, 10, false)` 在解码缺值、排序和分配名额前排除留出记录。复验后调用 `r.ReviewRefresh(ctx, semantic.RefreshSelection{Budget: 10, DiscoveryOnly: true})`，用相同参数重建上一轮计划。打开检查点后也可只读核对。每条请求按原判断分别返回新版本、判定及剩余缺口。Remaining 可指向另一字段，不能仅因待办从前十名消失就结案。

FieldObserved 表示判断实际观察到原字段，仍可能产生反例。FieldSkipped 表示判断没有走到该字段，FieldMissing 表示仍然缺值。CurrentPin 仅表示当前快照中有相应记录。主记录消失且样本覆盖不完整时，UnconfirmedAbsence 为真，应等待补齐。仅当主样本完整时才标记 Withdrawn。此接口不能证明外部采集动作是否执行。

## 只给观测范围，让内核选题

两份数据按记录键对齐。调用方给出数据源、预算、空闲的分支名前缀和未使用的判断键。默认从原始文本提取词项，从 JSON 对象的嵌套字段提取原生布尔值，并从数组提取路径特征。其他场景可传入自定义 `ContextSchema`，例如用 `Feature{Path: "/alarm", Boolean: true}` 读取原生布尔值。字符串 "false"、缺失和 null 都不会当作布尔假值。

如果主数据源是 JSON 对象，设置 `search.JSONText = true`。内核会按嵌套字符串的 JSON Pointer 分开统计词项。同一个词出现在标题和正文时可形成两个独立条件。字段名和非字符串不会成为词项，缺失、null 或类型变化保留为未知。选题仍只看发现集，每个路径先选首个候选，再轮流分配剩余名额。分支归档保留原路径和匹配规则，复验沿用原解释。支持字符串数组和对象数组元素中的嵌套字符串。显式传入 Schema 时以该定义为准。

数组词项名编码为 `[数组路径, 元素内路径, 词项]`，直接读取字符串数组时第二项为空。各元素独立分词，重复命中只按一条记录计数。数组中有一项命中即可确定为真。没有命中且有元素缺失或类型不对时保持未知。空数组对字符串存在性查询返回假。只有观察到完整的未命中记录才提出候选，部分缺失不能构成对照。当前只展开一层数组。

可单独调用 `TextVocabulary.InferJSONFeatures` 预览候选。一次扫描中，布尔字段和路径特征共用 Limit 和 MaxDistinct。布尔字段以 JSON Pointer 命名，发现集中至少要有 MinDocuments 条真值和一条明确的假值。支持对象下的布尔数组和对象数组内的布尔字段。验证集不参与选字段。只需要路径时仍可用 `InferPathFeatures`。

例如 `Feature{Path: "/checks", ItemPath: "/passed", Any: true, Boolean: true}` 判断是否至少有一项通过。省略 ItemPath 可直接读取布尔数组。只要一项为真，其他项缺失时仍返回真，Trace 中 Partial 为真。只有非空数组中每项均明确为假时返回假。空数组、只有假值和缺失值混合的数组均保持未知。Items 只统计原生布尔值，同一条记录即使多个元素命中也只贡献一次支持。此模式不接受字符串正则或同元素过滤条件。

```go
search := semantic.Exploration{
    Domain: "notes", Target: "facts",
    Vocabulary: semantic.TextVocabulary{MinDocuments: 3, Limit: 24, MaxDistinct: 100000},
    Policy: belief.Policy{MinDiscovery: 3, MinValidation: 1},
    MaxPairs: 576, Samples: 2,
}
trial, err := search.Run(ctx, archive, root, actor, prefix, "prediction")
if err != nil {
    return err
}
changes, err := trial.Review.Recheck(ctx, nextSnapshot)
if err != nil {
    return err
}
```

自动探索会在分配字段名额前检查发现集样本量。设 m 为 MinDiscovery，候选触发词至少需要 m 条明确未命中的记录作为对照。候选目标至少需要 m 条命中和总计 2m 条可观察记录，才能同时满足触发组和对照组的最低要求。空数组可以证明路径未出现，含缺失项的数组只能证明已观察到的命中。留出集不参与计数。通过筛选后仍需逐对验证两组的实际对齐数量和关联方向。单独预览词表和显式提供 schema 时不做这一步预筛。

首次探索可直接调用 `report, pair, err := q.StartExploration(ctx, db, root, actor, prefix, key)`。同一次选题生成诊断报告并决定是否开分支。先检查 `err`，超预算或发布失败等错误会向上传递。发布出错时，检查非空 `pair` 的 `Heads`，可能已有部分分支发布。

成功且 `pair == nil` 表示当前发现集在给定配置下不足以选出有分歧的假设。此时没有发布分支，可根据报告补证，在新快照上复用原前缀重试。成功且 `pair != nil` 时，两条分支已经在同一快照上验证，可读取 `pair.Review`。这个入口仅用于首次探索，不接收 `Since` 或 `Focus`。`Run` 仍保留原有的 `ErrNoCompetition` 行为。

连续接收快照时，可调用 `pair, err := q.AwaitCompetition(ctx, db, root, actor, prefix, key, next, waiting)`。内核先检查起始分支。尚无竞争假设时，把诊断交给可选的 `waiting(report) error`，再调用 `next(ctx) (*branch.Branch, error)` 接收同一归档中按顺序到达的分支。重复快照、只有游标推进或只有留出样本变化时跳过选题。结果先到而同键的域记录尚未出现时，结果的增删和修订也不会触发选题。域记录到达后，内核会读取该快照上已有的结果。发现集中的域记录变化、已对齐结果的变化，以及这两个来源的覆盖范围变化都会触发重新选题。首次选中后用当次完整快照验证并发布，随即停止读取。

等待时通过 `before.AnyChange(ctx, after, match)` 检查证据变化，无需构造完整差异列表。首次命中后停止调用判定函数，仍会检查剩余版本的一致性。版本冲突会终止探索。判定函数应无副作用，游标和覆盖范围不属于记录变化，探索内核另外检查相关来源的覆盖范围。

数据源负责按序供给分支并响应取消，流结束返回 `nil, nil`。若此时仍无竞争假设，接口也返回 `nil, nil`。回调错误会中止等待。该接口不启动后台轮询，不保存消费进度。跳过的快照不会产生诊断，已有诊断仍引用原快照。

上层 AI 可调用 `q.InspectDiscovery(ctx, snapshot)` 只读检查首次探索，或在 `Run` 返回 `ErrNoCompetition` 后用同一配置和快照定位原因。它复用选题逻辑，不读取留出样本，不发布分支。未找到竞争假设时正常返回报告，超预算或解码失败则返回错误。它只适用于初始探索，拒绝带 `Since` 或 `Focus` 的请求。

先看 `Triggers` 和 `Outcomes`，分别统计入选或手工指定的触发字段和结果字段。自动推断若缺少触发字段或不足两个结果字段就会提前停止，后续零值不代表不存在关联。再看正关联数 `Positive` 和实际构造的比较对数 `Trials`。最后，`Agreed`、`Opposed`、`Missing` 分别统计触发成立时两个结果相同、相反、至少一个缺失的次数。一次计数对应一个比较对和一条记录，同一记录可以参与多次比较，不能把这些次数当作独立样本数。

自动推断时，`report.Screen` 解释结果字段为何未入选。显式 schema 没有这项报告。`Considered` 是生成的不同结果谓词数，每个谓词只按第一项未通过的检查计数。

- `FewHits` 表示命中数低于 `MinDocuments` 与 `MinDiscovery` 中的较大值。
- `NoMiss` 表示未观察到明确为假的结果。字段缺失和无法判定的数组不会算作假。
- `TooSparse` 表示已知真假记录合计少于两倍 `MinDiscovery`。
- `Eligible` 是通过以上检查、尚未按词表上限截断的数量。

`Closest` 给出词表之外优先调查的谓词及已知命中和未命中数。初筛未通过的谓词和已通过初筛但因词表容量落选的谓词都参与比较。所有谓词都已入选时为空。内核假设其他候选的计数不变，计算每个落选谓词同时通过初筛并进入当前词表所需的最少额外观测数。词表满时，按末位的命中数和同分字段名顺序计算门槛。优先选择有足够未知记录、且所需观测最少的候选，平局时按命中数、未命中数和定义排序。若没有这样的候选，则保留最接近词表门槛的诊断，不发出补查请求。

`Screen.ShortlistCost` 是选中谓词进入当前词表的上述估算值。它可能高于仅通过初筛所需的 `Closest.MinAdditional`。例如，候选已通过初筛，且与末位字段命中数相同，但按名称排序落后，此时 `MinAdditional` 为零，`ShortlistCost` 为一。若有未知记录，内核可优先核查其中一条。其他字段也可能随新记录变化，因此该估算不保证实际入选。

`DiscoveryCases` 统计发现集的主数据记录，包含没有对应结果的记录，不含留出集。`Unknown` 是该谓词在这些记录中无法判定的数量。`MinAdditional` 是通过初筛至少还需的已知结果数，其中至少要有 `MinHits` 次命中和 `MinMisses` 次明确未命中，其余结果可以是真或假。`MinNewCases` 是保持已有明确结果不变、假设未知结果均可按最有利方向补齐时，仍需新增的记录数。

例如，一个谓词缺一次明确未命中。如果所有发现样本都已命中，就需要新记录。如果还有一个未知结果，可先检查能否补齐。缺少可选字段并不保证可以补齐，也不能当作未命中。这些下界不考虑与触发条件的对齐，只用于安排调查优先级。

`report.Screen.Requests` 是供上层 AI 核查的记录列表。内核只复查 `Closest.Feature`，跳过留出集。有足够未知记录时，请求数取 `Samples` 和 `ShortlistCost` 的较小值。单批预算不足时可分批补查并重新评估。`Samples` 为零时只返回诊断。每个请求的 `Domain` 指向主记录，`Target` 指向同键的结果记录。如果该键在结果快照中不存在，`Target` 为零值。上层可用报告对应快照的 `Resolve` 读取非零引用，检查字段缺失或数据不完整的原因。

当候选已通过初筛、未知记录多于本批可查数量，且文本触发字段数不超过 `MaxPairs` 时，内核会在发现集上对这个候选额外做一次关联扫描。它从命中率差最大的正关联开始，选择第一个在未知记录中能观察到触发条件成立的规则。优先核查这些记录。若复查时触发条件仍成立且结果为假，该记录就是严格规则的反例。剩余名额从其他未知记录中补足，组内按主键排序。

`Screen.Guidance` 给出触发字段、提取定义、触发组和对照组的已知计数，以及请求列表中优先安排的前 `Prioritized` 条记录。没有合适的关联或无需排序时该字段为空，按主键顺序核查。定向抽样的命中率不能当作整体命中率，也不能代替独立留出验证。

这些请求不会写回数据，也不保证取得所需的真假结果。补查后可调用 `q.ReviewOutcomeChecks(ctx, before, after)`。它用相同配置在两份快照上重建初始探索报告，按 `Previous.Screen.Requests` 的顺序返回 `Results`。下一轮按 `Next.Screen.Requests` 安排核查。此接口只适用于自动推断的初始探索，不接受显式 schema、Since 或 Focus。

即使新快照选中了其他谓词，内核仍用原谓词解释每条旧请求。`OutcomeHit` 和 `OutcomeMiss` 分别表示谓词明确为真或假，不能直接当作蕴含规则的支持或反例。`OutcomePending` 表示结果记录缺失或字段仍无法判定。`OutcomeGone` 表示主键不在新快照内，不足以证明记录已删除。每项结果保留原请求和当前引用。旧请求不在新列表中并不代表已解决，需查看对应状态。

若原计划有 `Guidance`，每条结果还会返回 `GuidanceVerdict`。它用原触发字段的定义重新读取新快照中的主记录，包括用来补足名额的记录。不要根据原请求顺序假定触发条件仍然成立。

| 新快照中的触发条件 | 原结果谓词 | `GuidanceVerdict` |
| --- | --- | --- |
| 成立 | 真 | `belief.Supports` |
| 成立 | 假 | `belief.Contradicts` |
| 成立 | 未知 | `belief.Unknown` |
| 不成立 | 任意 | `belief.Outside` |
| 未知 | 任意 | `belief.Unknown` |

原计划没有定向规则或新快照缺少主记录时，`GuidanceVerdict` 为空。后一种情况由 `OutcomeGone` 标记。该判断只针对单条发现集记录，不改变留出集验证结果。

要判断原关联在新数据中是否还成立，可查看 `ReviewOutcomeChecks` 返回的 `GuidanceContrast`。它沿用原触发条件和结果谓词，按变更主键增量更新整个发现集的触发组与对照组计数，涵盖未被请求的记录。任一侧无法判定的记录计入 `Unpaired`，移出主数据集的记录从计数中扣除。即使原字段不再入选，也会继续复算。上一轮没有定向规则时该字段为空。

`Status` 区分 `ContrastPositive`、`ContrastTied`、`ContrastReversed` 和 `ContrastInsufficient`。触发组命中数或对照组已知记录数不足 `MinDiscovery` 时优先报告证据不足。单条反例可以推翻严格蕴含，同时触发组命中率仍可能高于对照组。

`GuidanceChanges` 与 `GuidanceContrast` 同时返回。它沿用旧定向规则，区分本轮补查列表内新出现的反例 `EnteredRequested` 和列表外新出现的反例 `EnteredUnrequested`。即使两轮反例总数相同，也可据此发现新反例。键在两个来源中同时更新时只计一次，留出记录不参与统计。

`Exited` 表示旧反例在新快照中不再被观测为反例，可能是结果更正、触发条件改变、证据缺失或主记录移出。不能把它直接算成支持证据。`Examples` 按快照变更顺序保留至多 `Samples` 条列表外新增反例，分别用旧快照和新快照解析 `Before` 和 `After` 中的非零引用。列表内的反例可从 `Results` 中按 `GuidanceVerdict` 查找。

`EnteredFrom` 按旧状态统计全部新增反例，`ExitedTo` 按新状态统计全部退出的反例。二者分别合计为 `EnteredRequested + EnteredUnrequested` 和 `Exited`。每条列表外样例的 `Prior` 给出原判定，旧主记录不存在时为空。

| 分类 | 进入反例集前或退出反例集后的状态 |
| --- | --- |
| `Supports` | 触发条件成立，结果明确为真 |
| `Outside` | 触发条件明确为假，即使结果缺失也归入此类 |
| `Unknown` | 触发条件未知，或触发成立但结果未知 |
| `Absent` | 主键在相应快照中不存在 |

判断此前的支持证据有多少被推翻时，使用 `EnteredFrom.Supports`。补齐未知结果才发现的反例计入 `EnteredFrom.Unknown`。判断有多少旧反例变为支持证据时，只看 `ExitedTo.Supports`。

旧反例因证据缺失而无法再判定时，`GuidanceChanges.Rechecks` 会列出待复查记录。`RecheckCount` 是全部待复查数量，返回列表按快照变更顺序最多取 `Samples` 条。每项都有原反例的 `Before` 引用和新快照的 `After` 引用。`Missing` 给出应先检查的数据源和字段。若两侧都缺失，先核查触发条件。只有触发条件仍明确成立时才要求补查结果。

`Availability` 区分记录存在但字段不可用、完整快照中记录不存在、不完整快照中记录尚未确认。完整主数据快照中已移出的键不再属于当前调查范围，不生成复查项。触发条件变为假或已有明确支持证据时也不生成。上层可用固定的原快照与后续快照再次调用 `ReviewOutcomeChecks` 刷新列表。此列表只描述旧定向规则的证据缺口，与新一轮选题的 `Next.Screen.Requests` 分开计算，不会写入源数据。

若要处理超出样例上限的全部变化，可调用 `q.ObserveOutcomeChecks(ctx, before, after, observer)`。它与 `ReviewOutcomeChecks` 返回相同的报告，按快照变更顺序同步调用 `semantic.GuidanceObserver` 中的可选回调。每条列表外新增反例传给 `Unrequested`，每条因证据缺失产生的复查项传给 `Recheck`。回调接收值副本，也会收到报告中保留的样例，上层无需再重复处理这些样例。原请求的判定仍从 `Results` 获取。

保持原选题配置不变，避免为了取全复查项而增大 `Samples`，这会影响原补查计划。回调返回错误时复查中止并返回空报告。前面已执行的回调不会自动回滚，上层可暂存结果，整次调用成功后再提交待办更新。

对已经生成的复查项，可调用 `q.FollowGuidanceRechecks(ctx, baseline, interrupted, current, visit)`。传入原定向规则所在快照、出现缺口的快照和当前快照，保持原探索配置。内核从前两份快照重建全部复查项，再用原字段定义核查当前证据。即使新一轮已经改查其他假设，也不会丢掉旧任务。只需要计数时，`visit` 可以传 `nil`。

复验前会两两检查三份快照。如果同一来源、同一键的同一版本在中间消失或被替换，后来以不同内容重现，内核会在首次回调前返回 `evidence.ErrEvidence`。上层应保留原待办，核对来源版本。单独调用 `Snapshot.CheckCompatible` 也可检查两份快照，省去构造差异列表的开销。该检查无法推断快照的时间顺序。

每次回调的 `Request` 是原任务，`Current` 是当前引用。若 `Pending` 非空，上层可据此更新待查字段。例如，补齐触发条件后，仍可能需要检查结果字段。其余情况按以下计数归档。

- `Confirmed` 表示原反例重新得到证实。
- `Supports` 表示当前记录转为支持规则。
- `Outside` 表示触发条件不再成立。
- `Retired` 表示主键不在当前完整主数据快照内。快照不完整时仍计入 `Pending`。

该接口只跟进指定批次，后续新出现的缺口由新的复查批次处理。它不写入待办。回调出错时，丢弃本次回调结果。

若要判断旧候选的证据缺口是否缩小，可比较 `Previous.Screen.Closest` 与 `Reassessed`。后者固定旧谓词，用新快照的发现集复算命中、未命中、未知和剩余缺口。即使没有发出请求或新一轮换了候选，也会复算。只有旧词表已包含全部候选时该字段才为空。旧谓词的计数从上轮结果出发，只调整两份快照间有变化的主键，同一键两侧都变化也只调整一次。两轮选题报告仍分别重建。

`Reassessed.MinAdditional` 为零只表示满足初筛数量门槛，是否进入词表、能否与触发条件形成正关联、是否通过留出验证仍需分别检查。复算包含批次内所有变化，不能把缺口变化归因于单条请求。

要检查补查结果本身是否足够，可比较 `RequestedOnly.ShortlistCost` 和 `Progress.Field`。前者固定旧词表的竞争门槛和其余观测，只将旧请求中已明确为真或假的结果从未知移入对应计数。主记录移出或仍无法判定的请求保持原状。`Previous.Screen.ShortlistMinHits` 给出原词表门槛至少还需要的命中次数，可能高于初筛要求的 `MinHits`。

- 剩余成本大于零但新词表已收录该字段，说明单独补齐这些结果不足以重现入选。
- 剩余成本为零但新词表未收录该字段，说明补查结果足以达到原门槛，其他变化仍可能改变排序。例如，同一条记录也可能让竞争字段增加一次命中。

反过来，`WithoutResolved` 从新快照出发，只把已补查出明确结果的旧谓词值临时视为未知。同一记录上的其他谓词保持新值。`Progress.HitFloor` 是旧谓词在新词表中需要达到的总命中数。计算时先排除它自身，按其他候选的同分顺序确定门槛。若它已经入选，词表外的第一名也会参与计算。达到命中门槛后还要满足明确未命中和总观测数的要求。

若 `Progress.Field` 非空而 `WithoutResolved.ShortlistCost` 为零，说明即使遮掉这些结果，旧谓词仍可入选。若剩余成本大于零，说明在其余观测不变的条件下，遮掉这些结果会使它落选。这两种推演不会创建快照或分支，也不证明因果关系。旧词表已包含全部候选时，`RequestedOnly` 和 `WithoutResolved` 均为空。

`Progress` 按原谓词的完整定义追踪它在下一轮发现集中的去向。它和 `Reassessed` 同时返回，即使 `Samples` 为零也可使用。

- `Field` 是该定义在新词表中的字段名。若初筛已通过但名称为空，说明它没有进入新词表。
- `Positive` 统计以该字段为结果的正关联数。`Trials` 统计包含它的比较对数。`Opposed` 统计这些比较对中触发成立且两个结果明确相反的次数，同一记录可被不同的比较对多次计入。若因触发字段不足或结果字段少于两个而提前结束，这三项都为零。
- `Selected` 表示发现集最终选中的一对假设包含它。复查本身不会开分支或使用留出集。实际分支验证需在同一快照和配置下调用 `Run`。

每个触发条件先按命中率差排序，比较条件成立和不成立的两组。内核将最强的正关联与其余候选逐一比较。只统计条件成立且两个结果明确相反的记录。设分歧数为 d，按较弱的命中率差乘以 d/(d+MinDiscovery) 选一对。没有可比较的候选时返回 `semantic.ErrNoCompetition`。这个分数用于分配探索预算，不能证明因果关系，两条预测也可能同时被推翻。

选题只看发现集。冻结规则后才验证留出集。读取 `trial.Choices` 查看对照组，调用 `trial.Review.Target.Counterexamples(3)` 和 `trial.Review.Source.Counterexamples(3)` 取回证据。新快照由调用方提供，`changes.Target.Changes` 和 `changes.Source.Changes` 记录逐条判定变化。两个分支分别以 CAS 发布，发生部分失败时查看 `trial.Heads`。基线不移动，不自动合并。

用 `KF_AUTO_REPO=/path/to/repo go test -count=1 -v ./workplace -run '^TestAutoExploreGit$'` 回放本地历史。前 80% 的非合并提交按键划分发现集和留出集，剩余 20% 用于增量复验。测试只向临时数据库写入。设置 `KF_AUTO_JSON_TEXT=1` 后将提交标题和正文作为两个嵌套字段输入，设为 `KF_AUTO_JSON_TEXT=lines` 时标题作为单元素数组，正文按行拆成数组，默认只取纯文本标题。目标数据源默认提供文件路径数组。设置 `KF_AUTO_FACTS=status` 时只提供各类变更是否出现的布尔字段，`KF_AUTO_FACTS=mixed` 同时提供两者。`KF_AUTO_FACTS=items` 为每个变更文件提供一个布尔对象，测试会把分歧样本的两份归档解释与原始变更状态对照。

### 只为新增或反转的分歧开分支

在新快照上创建基线后，设置 `search.Since = oldRoot.Snapshot()`，用新前缀调用同一个 `Run`。两份快照须有相同范围和数据源，先后顺序由调用方指定。返回值的 `PriorSnapshot` 标明比较起点，`Disagreements` 是当前发现集的全部分歧，`NewDisagreements` 是用于排序的新增或反转分歧数。用 `trial.Review.Explain(trial.ExampleKey)` 可追溯其中一个当前样本。未设置 Since 时按全部分歧排序。

内核用当前同一套字段定义解释新旧记录。条件成立、两项预测均可观测且结果相反时，才算分歧。只更新无关字段、重复写入相同内容、字段丢失、记录撤回和仅留出集变化都不会单独触发新分支。无可选题时返回 `semantic.ErrNoCompetition`。原有判断仍应通过 `Recheck` 检查这些变化。设置 Since 后，先比较快照清单。若没有内容发生变化且两侧均存在的发现记录，直接返回，不推断词表。否则候选排序只比较这些变化记录，按键去重。RankedCases 给出参与排序的记录数。词表推断和关联统计仍扫描当前发现集，两条入选规则仍做完整验证。全部分歧数取自验证结果，扣除留出记录，缺失和条件不成立均不计入。可用 `KF_AUTO_LIMIT` 限制本地 Git 回放的非合并提交数。

### 随复验更新反例待办

`step, err := trial.Review.Recheck(ctx, nextSnapshot)` 成功后，`step.Counterexamples` 按记录键返回发现集里进入或离开反例状态的变化。每条记录只有一项，Before 和 After 的 Left 对应 Target，Right 对应 Source。两条预测同时被推翻也会出现，即使 `step.Divergences` 为空。留出集仍参与验证，不能从这个待办接口进入下一轮选题。

上层按假设身份和记录键分别更新两侧待办。进入 Contradicts 时新增或重开核查。转为 Supports 时已有支持证据，转为 Unknown 时仍需补证，Outside 表示条件不再成立。两个空判定表示记录已不在本轮范围内。若 UnconfirmedAbsence 为真，当前覆盖不完整，不能确认撤回。此增量只描述跨越反例状态的变化，后续补证由 `ReviewRefresh` 跟踪。

使用 `step.ExplainCasesAt(ctx, 1, keys)` 查看上轮证据，当前证据用 `step.ExplainCases(ctx, keys)`。只查询当时存在的键。通过 `OpenReplayCheckpoint` 恢复后，可调用 `review.CounterexampleUpdates(ctx)` 从已归档的父子判断重建最近一轮增量，无需信任外部缓存。持久化业务待办和去重由上层负责。

底层调用方如果同时需要分歧和反例增量，可用 `belief.CompareReplayDelta(ctx, left, right, nextLeft, nextRight)`。Recheck 已使用这条路径。两个子判断必须各自直接继承对应的父判断。内核按记录键归并两个变更索引，一次遍历生成两份结果。打开缺少父子变更索引的完整检查点时会回退到全量对比。Divergences 包括留出集分歧，Counterexamples 仅来自发现集。只需其中一种结果时可以继续调用 `CompareReplays` 或 `DiscoveryCounterexamples`。

### 用新反例发起下一轮探索

把复验时新出现的反例交给数据库，寻找同一个条件下的其他预测。使用复验前的快照和复验后的干净基线。也可以对 `OpenReplayCheckpoint` 返回的 review 调用 `CounterexampleFocus`。

```go
focus, err := step.CounterexampleFocus(ctx)
if err != nil {
    return err
}
retry := search
retry.Since, retry.Focus = previousSnapshot, focus
alternative, err := retry.Run(ctx, archive, updatedRoot, actor, freshPrefix, "prediction")
if err != nil {
    return err
}
```

Focus 根据归档的父子判断重建，绑定前后两份快照和主数据源。外部修改 Counterexamples 不会改变选题。只有发现集中刚进入反例状态的记录参与排序。第一条预测保留失败的规则，第二条必须有相同的前提，并在新反例上命中。两条旧规则即使换了字段名也不会被当作新候选。若原预测已不满足最小支持数或正关联，预算不足两个目标字段，或没有可区分的新预测，返回 `semantic.ErrNoCompetition`。

`alternative.NewDisagreements` 只统计原预测刚被推翻且新预测获得支持的发现记录。两条规则仍按当前完整快照验证。命中新反例不代表新预测成立，更换预测目标也不证明原判断已修复。保留旧分支，检查独立证据后再决定是否采纳。

### 在有限预算内保留原预测

Focus 自动推断时，直接复用归档中失效预测的触发条件和目标定义，跳过主数据源的重新分词。即使数据分布变化、旧词跌出高频词表，也能按原定义核对。仅适用于当前布尔正关联探索，要求两侧谓词均为真。显式 Schema 仍以调用方定义为准。

目标字段与新候选共用 Vocabulary.Limit。至少留一个名额给新候选。分配名额前，内核先查看本轮复验的发现集计数。若原规则的支持数或条件不成立的记录数低于本次搜索的 `MinDiscovery`，就跳过该侧。后一个计数是可用对照样本数的上限，因为其中仍可能缺少目标字段。留出样本不参与筛选。两侧都通过初筛但名额不足时，以新增发现集反例较多的一侧为先，同数时先保留 Target。只读入有新反例的规则，若仅保留一种触发条件，选新候选前排除同一条件下已测试的目标定义。仍会扫描当轮目标数据，MinDiscovery、MaxDistinct 和 MaxPairs 继续生效。用 `KF_AUTO_FOCUS_LIMIT=2` 可单独收紧本地回放中反例探索的字段预算。

如果两个原预测都通过初筛，但目标字段预算只够一个原预测和一个候选，内核先检查反例较多的一侧。设另一侧有 m 条新增发现集反例，原规则在条件成立且结果已知的发现样本中命中率为 r，即 `Supports / (Supports + Contradicts)`。对照组命中率最低为零，原规则的命中率差最多为 r。即使候选解释全部新增反例且没有损失，分数也不会超过 `r * m / (m + MinDiscovery)`。首个可跟踪候选达到这个上限即可停止。否则内核在同一快照上尝试另一侧，按下文的净增量分数选较高者，同分保留首选侧。

若两侧都只有供检查的候选，保留首选侧的结果，继续复验原有预测对。第二次尝试复用变化记录清单，可能多扫描一次词表和关联，两次分别遵守相同的搜索预算。取消、预算超限或其他错误直接返回。两次选题都在发布前完成，最多发布一对分支。

上层可用 `Competition.FocusAttempts` 查看两个原预测争用一个名额的过程。按尝试顺序排列，`ReferenceRevision` 标识本次复验的原判断。每侧都有新增反例数 `NewFailures` 和分数上限 `Ceiling`。先检查 `Evaluated`，未搜索的一侧没有实际得分。已搜索时，`NewMatches` 为零表示未找到合格候选，有命中但 `Score` 为零表示按 `PriorSupport` 扣除损失后没有净增量。`Selected` 指示最终发布哪一对分支，不代表验证通过。其他搜索模式下两个元素均为零值。

当 Focus 自动推断目标字段时，已测试的定义即使换名也会被排除。若新定义的默认名称被旧别名占用，内核保留旧别名，给新字段逐个加上 `#` 前缀直到名称可用。例如旧规则用 `/stable` 表示路径 `/a`，新发现的路径 `/stable` 可用 `#/stable` 表示。上层应从 `Predictions()` 读取实际定义，不能把字段名当成 JSON 路径。普通 schema 扩展仍跳过占用的名称。

自动推断时，避让旧别名添加的 `#` 前缀不参与同分排序。字段名额不足时按推断出的原始名称打破平局。最终选题时，若候选的跟踪资格、分数、候选命中率差和支持数都相同，也使用原始名称。显式传入的自定义 Schema 保留原来的名称比较规则。

通过 `ExploreNext` 选题时，`NextStudy()` 会返回一份独立的 `FocusAttempts`。保存研究检查点后，可从 `OpenStudyCheckpoint` 或 `StudyHistory` 返回的 `Decision.FocusAttempts` 读取这份摘要。旧检查点未保存摘要，读取时为零值。单独调用 `Run` 或只保存复验检查点不会保存选题摘要。

读取研究检查点时会核对分数范围、是否尝试第二侧及获选结果的一致性。`StudyDiscoveryHistory` 还会核对两侧版本是否属于原复验。新检查点还保留每侧入围候选的 `Challenger` 和 `MinContrast`。前者包含假设 ID、规则、条件与结果字段的提取定义及验证策略。后者是参照和候选在发现集上的命中率差中较小的一个。用 `Challenger.Policy.MinDiscovery` 和下文公式可复算继续跟踪的得分，净增量不为正时 `Score` 为零。读取时会校验提取定义能否编译，并复算得分。

未搜索、没有入围候选或旧版仅保存计数时，`Challenger.Hypothesis` 为空。未获选的候选默认只保留定义和发现集统计，没有发布分支。复算得分只能检查摘要内部一致性。

需要查看落选候选在同一证据上的表现时，调用 `results, err := semantic.VerifyStudyCandidates(ctx, db, studyID)`。内核从原复验检查点恢复快照和参照字段，重建每侧的两字段目标 Schema，核对假设 ID，再用归档策略逐条验证。每个结果的 `Attempt` 是 `Decision.FocusAttempts` 的下标，`Selected` 表示当时是否获选。`Verification.Discovery` 与 `Verification.Validation` 分列支持、反例、条件不成立和未知计数。

用每项的 `Counterexamples` 追踪反例去向。参照对象是 `Counterexamples.Prior` 所指的本轮原判断，比较时快照不变。不同候选可能对应不同参照，不能直接用计数差判断优劣。

- `Discovery` 和 `Validation` 仅统计各自参照中的全部反例，包含此前已有的反例。候选命中记为 Supports，仍然矛盾记为 Contradicts。Unknown 需要补证，Outside 表示不适用。命中不代表原判断已修复。
- `IntroducedDiscovery` 和 `IntroducedValidation` 统计候选在原反例集合之外产生的反例。每组中，仍矛盾数加新引入数等于候选的总反例数。这里的变化来自解释方式，不能当成新数据引发的变化。
- `DiscoveryOrigins` 和 `ValidationOrigins` 将每组新引入的反例按原判定拆分。只有 `FromSupport` 表示失去原支持。`FromUnknown` 表示原来缺证，候选能作出判断且与观测矛盾。`FromOutside` 表示原规则没有覆盖该记录。三项之和等于对应组的新引入数。Focus 候选沿用相同触发条件，因此 `FromOutside` 应为零。比较不同触发条件时，这一项可能非零。
- 预览不生成判断版本，因此 `Counterexamples.Candidate` 为空。用结果的 `Hypothesis` 标识候选。持有原判断的调用方也可通过 `Miner.PreviewAgainst` 在其快照上获取相同统计。

该调用只读，每个有定义的候选都需要完整扫描一次，不写入判断、不移动分支，也不改变历史选题。没有定义的项不返回，空列表表示无可复验的入围候选。缺少所需证据、假设 ID 不一致或取消时返回错误，不返回部分结果。留出集用于选题后的审计，若根据结果改选，应另取独立数据验证。

若要复核候选为什么有区分力，调用 `semantic.StudyCandidateContrast(ctx, db, studyID, result.Attempt)`。它按检查点的两字段目标 Schema 在原快照上重新统计发现集，返回参照和候选两条关联 `Reference`、`Candidate`，包括未发布的候选。两条关联的提案都使用这次比较的 Schema，查找原判断时用 `ReferenceRevision`。

每条关联的 `With.Support` 和 `WithMisses` 分别表示触发组命中和未命中，`Without.Support` 和 `WithoutMisses` 对应对照组。`Difference()` 返回两组命中率之差。`Unobserved` 单独统计无法同时观测条件与结果的记录，包括条件不成立但结果缺失的记录，因此它与严格蕴含判断的未知数可能不同。内核核对候选假设 ID、参照支持数和反例数，以及两条关联中较小的命中率差 `MinContrast`。不一致时返回错误。此操作不使用留出集，不重跑词表搜索，也不发布判断。

要检查“条件不成立时，结果是否也经常出现”，调用 `semantic.StudyCandidateControls(ctx, db, studyID, result.Attempt, perGroup)`。它在复核 `Contrast` 的同一次发现集扫描中，只对触发条件明确为假的记录分组。触发条件未知或为真的记录不会进入对照组。对照组的命中可能削弱关联，但不构成正向蕴含的反例。

`Groups` 按参照与候选的结果组合分组。两边分别标为 `ControlHit`、`ControlMiss` 或 `ControlUnknown`。如果两个结果都未知，`MissingRecord` 区分目标记录缺失和已有记录中字段解不出来。各组 `Count` 是完整计数，按记录键顺序保留前 `perGroup` 条 `Samples`，限额须为正。`Trigger` 和 `Outcome` 是对照分析实际读取的版本引用，结果记录缺失时后者为空引用。严格蕴含在条件为假时跳过结果读取，因此 `StudyCandidateEvidence` 的读取记录与这里可能不同。复核失败时不返回部分样本。

`ReferenceSensitivity` 和 `CandidateSensitivity` 分别回答“如果补齐对照组的未知结果，正关联还成立吗”。`Unknown` 按全部对照记录计数，与抽样限额无关。固定已观测到的触发组，假设未知对照结果全部命中，得到命中率差下界 `MinDifference`。假设全部未命中，得到上界 `MaxDifference`。这是缺失值情景分析，不能用作统计置信区间。

`HitsToNeutralize` 表示至少补出多少条命中就能让命中率差降至零或以下，其余未知结果保持未知。值为零表示即使全部命中也无法消除正关联。例如触发组命中 2/3，对照组命中 1/2，补出一条对照命中就会打平。上层可优先检查这些缺失项。此计算不更改原判断，不使用留出数据。直接调用 `Association.ControlSensitivity(unknown)` 时，只传入明确未触发且结果未知的记录数，不能用包含其他缺失原因的 `Unobserved` 总数代替。

若希望内核主动挑选下一批要补查的记录，可用当前 Schema 的 Miner 调用 `plan, err := m.PlanControlChallenge(ctx, snapshot, domain, target, minHits, maxPairs, budget)`。它扫描发现集中的布尔关联，选出最少需要几条新增对照命中就可能失去正关联的假设。门槛相同时沿用 `Contrasts` 顺序，优先考虑观察到的命中率差更大、联合支持更多的规则。返回空计划且没有错误，表示当前字段与支持度限制下未发现能被这种补查消除的正关联。

`plan.Association.With.Rule.Then` 指定应检查的数据源和字段，`plan.Sensitivity` 给出门槛。内核只为获选规则再扫描一次发现集，核对缺失数量，按键序返回最多 `min(budget, HitsToNeutralize)` 条 `Requests`。每条包含已确认条件为假的 `Trigger` 版本和结果记录的 `Outcome` 版本。后者为空引用表示当时缺整条记录，使用 `Trigger.Key` 定位。未知触发和留出记录不会进入请求。

计划是只读的。采集适配器应在新快照上提供实测结果，然后重新调用该接口。没有新证据时，重复调用会得到同样的计划。门槛只说明需要多少次命中，不能预言这些记录会命中，也不表示正向规则已被证伪。

对照数据更新后，用同一个 Miner 和原筛选参数调用 `m.ReviewControlChallenge(ctx, before, after, domain, target, minHits, maxPairs, budget)`。它检查快照范围与来源是否一致，在旧快照上重建 `Previous`，按请求顺序返回 `Results`，并用新快照独立生成 `Next`。每条结果保留原请求与当前版本。重建计划不能证明采集动作实际执行过。

- `ControlHit` 与 `ControlMiss` 仅表示仍为对照的记录上明确观察到真或假。
- `ControlPending` 表示触发条件仍为假，结果却无法判定。结果记录本身缺失时 `Current.Outcome` 为空引用。
- `ControlTriggered`、`ControlUnknownTrigger`、`ControlGone` 分别表示条件转真、条件未知或键已不在当前范围内。来源不完整时，键缺席不足以证明被删除。

`Retained` 给出原规则在新发现集上仍符合条件的正关联，即使下一批改查别的规则也能追踪。如果旧快照有计划，`Assessment` 会在筛选前复算原规则，保留触发组和对照组的命中与未命中数。缺少任一布尔值的记录计入 `Unpaired`。没有旧计划时 `Assessment` 为空。

任一字段出现非布尔值时，优先返回 `ContrastNonBoolean`，由 `NonBooleanTrigger` 和 `NonBooleanOutcome` 标明字段。否则，触发组命中数或对照组可比较记录数低于 `minHits` 时返回 `ContrastInsufficient`。其余情况按触发组命中率高于、等于或低于对照组，分别返回 `ContrastPositive`、`ContrastTied` 或 `ContrastReversed`。只有正关联保留在 `Retained` 中。方向反转描述两组的相对频率，单条反例则要求触发为真且结果为假。

`Next` 为空也不表示每个旧请求都已解决，上层要逐条核对 `Results`。两个快照之间可能同时发生其他变化，不能把整体变化都归因于本批补查。

要判断仅靠补查能否改变原判断，可比较 `RequestedOnly` 与 `Assessment`。前者冻结原发现集，只把原请求中触发仍为假且结果已知的记录从未配对移入对照组。其余请求保持原状。没有旧计划时该字段为空。如果 `RequestedOnly` 仍为正关联，而 `Assessment` 已反转，说明单独补入这些结果不足以重现反转。反过来，`WithoutResolved` 从新发现集中暂时遮掉同一批已补齐的对照结果，保留其他变化，包括字段类型变化、触发条件改变和记录移出。没有旧计划时该字段为空。如果它和 `Assessment` 都反转，说明即使缺少这批补查结果，其他变化也足以重现反转。如果它返回 `ContrastInsufficient`，只能说明遮掉后证据不足。两种推演均复用扫描计数，没有生成新快照，也不能证明因果关系。此过程不使用留出集，也不写入数据。

要复核数据库为什么继续跟踪某个候选，调用 `semantic.StudyCandidateImpact(ctx, db, studyID, result.Attempt, perPair)`。它沿参照判断读取经过验证的直接父版本，按本轮发现集重新计算两个群体，落选候选也能查。

- `NewFailures` 只统计参照本轮转为反例的记录，包括新进入的键。父版本已经矛盾的键不计入。这里的 `Supports` 是候选在这些记录上的命中数，只表示符合另一条规则。
- `PriorSupport` 统计本轮参照支持的所有记录在候选上的判定，包含本轮新增支持。用 `NewFailures.Supports - PriorSupport.Contradicts - PriorSupport.Unknown` 复核净增量。净增量为正才允许跟随，候选之间还要比较对比度和得分。

结果包含父快照和本轮快照的 ID。`Samples` 按记录键排序，每种参照与候选判定组合最多返回 `perPair` 条，可以继续调用 `StudyCandidateEvidence`。限额必须为正。检查遍历发现集键，只对上述两组解码候选，不使用留出集。父版本不可用、缺少候选定义或复算计数与归档不一致时返回错误。此接口不重跑词表搜索或验证因果关系。持有参照判断的调用方可用 `Miner.PreviewImpact` 获取同样的计数和样本，自行对照归档。

若上层需要具体记录键来检查候选，调用 `semantic.StudyCandidateCases(ctx, db, studyID, result.Attempt, perPair)`。索引取自 `VerifyStudyCandidates` 的结果或检查点中的 `FocusAttempts`，可以指定落选候选。该接口只重新计算发现集，解码前跳过留出记录，不要求先跑完整复验。

返回的 `Key` 按记录键排序。`Verdicts.Left` 是归档参照，`Right` 是候选，至少一侧为 Contradicts。每种判定组合分别保留前 `perPair` 条，避免大量共同反例淹没新引入的反例。两侧都矛盾时，记录只出现一次。未知转为矛盾与支持转为矛盾分组返回。结果是抽样，不能据此结清未出现的待办。

`perPair` 必须为正，限制返回量，仍会扫描发现集。索引无效或缺少候选定义会返回错误。成功返回空列表表示该候选与参照在发现集都没有反例。持有原判断和对应 Miner 时，可直接调用 `PreviewCounterexamples`。

要追踪具体记录的证据，可将抽样得到的键传入 `semantic.StudyCandidateEvidence(ctx, db, studyID, result.Attempt, keys)`。每行的 `Reference` 来自原判断，`Candidate` 来自同一快照上的候选，即使该候选没有发布也能复查。`Pins` 标识实际读取的记录，`Missing` 列出读取时不存在的数据源，二者都不能定位到字段。前件不成立时不会读取后件，未读取不能推断为缺失。

打开归档仍需读取判断记录，候选只解码指定的发现集记录。输出保留输入顺序，重复键只计算一次，返回的切片彼此独立。空列表、未知键、留出键或取消请求会返回错误，不返回部分结果。此操作不发布判断，也不能替代全量复验。持有原判断时可调用 `Miner.PreviewEvidence`。

若要判断候选让哪些记录变得无法判定，可调用 `semantic.StudyCandidateGaps(ctx, db, studyID, result.Attempt, perGroup)`。它在原快照上扫描发现集，按原判断 `Reference`、候选首个取不到值的字段 `Field` 和记录是否缺失 `MissingRecord` 分组。记录存在但字段未解出时，先核对该版本的 schema 和内容。前件未知时不推测后件是否缺失。原反例变成未知仍需跟进，不能据此结清待办。

`Count` 为组内总数，`Keys` 按键序保留前 `perGroup` 条，可传给同一候选的 `StudyCandidateEvidence`。每条未知记录只计一次，各组总数之和应与候选复验的 `Discovery.Unknown` 相等。限额必须为正。该接口不会读取留出集载荷或修改分支。持有原判断时可直接调用 `Miner.PreviewGaps`。

在应用剩余字段名额前，先排除没有命中任何已保留规则新反例的候选。对每一侧分别统计字段在该侧新反例和当前支持记录上的命中总数。每侧的命中总数减去该侧当前支持数，得到该侧的净增量。按两侧中较大的正净增量优先分配名额。两侧的收益不能相加，缺失不计为命中。两侧都没有正净增量时统一按零排序。

分配名额前还要检查同一侧的对照记录。若候选在触发条件不成立的记录上全部命中，触发后的命中率再高也无法超过对照组。每一侧都需要命中新反例、至少一次明确的对照未命中、至少 `MinDiscovery` 条可判定的对照记录，且实际联合命中数达到最低要求。只有通过这些检查的侧才能贡献净增量。两侧都不满足时，该字段不占用候选名额。

即使对照组有未命中记录，候选也可能没有区分力。例如触发时命中 7/8，对照组命中 9/10，候选在触发时反而更少出现。内核在分配名额前，按每一侧的触发组与对照组分别统计候选字段明确的命中和未命中。触发条件未知的记录不进入任何一组，即使该记录的候选字段恰好命中，也不能抵消其他记录的未命中。触发组命中率必须严格高于对照组。

跨数据源规则可以通过 `Belief.ReadSourceAt(key, source)` 查询该条判断是否直接尝试读取指定来源。这个查询只查归档记录，读取时未找到记录也会返回真。需要核对版本或缺失地址时用 `Explain`。在自动探索的跨源蕴含规则中，只有触发条件成立才会读取结果来源。因此原判断为未知时，已尝试读取结果说明缺的是结果，候选在这条记录上的明确未命中仍要计入。只有未尝试读取结果时，才把这条记录算作触发条件未知。此推断不适用于同源规则或自定义读取顺序。

布尔值只统计明确的真假。文本数组中找到匹配项即可计为命中，只有完整且无匹配项的数组（含空数组）才计为未命中。字段缺失或数组里还有无法判定的元素时，不能据此推断未命中。筛选只使用发现集，后续仍需按冻结的规则在同一快照上复验，单独报告留出集结果。

例如只剩一个字段名额时，字段甲命中三个新反例但丢失两条原支持，字段乙命中两个新反例且保留全部原支持。在同一侧比较，乙的净增量为二，甲为一，优先选择乙。

正净增量相同时，优先选择触发组和对照组命中率差更大的字段。只比较产生该字段最大正净增量的那一侧。若两侧净增量相同且为正，取两侧中较大的命中率差。例如两个字段都能覆盖同样的新增反例且保留全部原支持，两者在触发组上都命中 8/8，但一个在对照组命中 4/8，另一个命中 0/8。只剩一个名额时，后者优先。

若正净增量和命中率差都相同，优先选择同一侧联合命中数更多的字段。联合命中要求触发条件成立且候选结果命中。比如甲在触发组命中 8/8、对照组命中 2/8，乙分别命中 9/12 和 0/8。两者的命中率差都是 75 个百分点。甲的全局命中更多，但乙在触发组有 9 条支持，比甲多一条，因此乙优先。两侧的净增量、命中率差和联合命中数按顺序比较，不能把不同侧的最优值拼在一起。

若仍然并列，或所有候选都没有正净增量，则按命中的新反例记录数、命中的原支持记录数、全局发现频次依次降序排列，同分按字段名排序。两个计数分别按记录去重，重复路径和两个分支同时失败均不会重复加分。字段筛选与最后的规则排序分开，候选仍需通过全发现集的正关联和最小支持检查。预算过小时可能错过其他候选，未找到替代预测不等于没有依赖。

### 同时核对原预测的支持样本

启用 Focus 时，`alternative.PriorSupport` 统计**当前快照**上支持第一条预测的发现记录。Supports 表示也支持第二条，Contradicts 表示与第二条冲突，Unknown 表示第二条缺少证据。两条预测共享触发条件。该统计在关联扫描期间完成，留出集不参与排序。

设 n 为新反例中支持候选预测的记录数，loss 为 PriorSupport 中 Contradicts 和 Unknown 之和。有正分候选满足 `n > loss` 时，优先在这些候选中选出下一轮可跟踪的预测。否则仍展示分数最高的正分候选供检查，保留原复验对象。

可跟踪的候选按净增加的支持数 `gain = n - loss` 计算权重。排序分数为两条预测中较小的命中率差乘以 `gain / (gain + MinDiscovery)`。例如两条候选都解释了 2 个新反例，其中一条在原支持记录中有 1 条无法观测，两条的 gain 分别为 1 和 2。分数仍考虑命中率差，净增加较多的候选不一定胜出。

没有可跟踪的候选时，检查用的分数仍为两条预测中较小的命中率差乘以 `n / (n + MinDiscovery + loss)`。缺失和反例在报告中分开计数，排序时都不算保留了原支持。即使只有一个候选，也可能出现 loss 大于 n 的情况。此接口用于选择值得验证的候选，不保证候选更优，也不自动替换原判断。未设置 Focus 时沿用原排序。

### 新数据到达后自动选择下一步

上层把新快照放入干净的数据库基线，使用新的分支前缀。可直接调用原实验的 Review 或上轮 Replay。传入初始搜索配置，Focus 留空。Since 可省略，内核会按归档 ID 打开上轮快照。若显式提供，必须与上一轮一致。

```go
step, err := trial.Review.ExploreNext(ctx, archive, updatedRoot, search, actor, freshPrefix, "prediction")
if err != nil {
    return err
}
```

内核先复验旧判断并生成 `step.Replay.Counterexamples`。若发现集产生新反例，优先沿失败规则寻找替代预测。成功时 Mode 为 `ChallengedPrediction`。如果没有合格的替代预测，再查找其他新增分歧，跳过上一对相同定义的规则，成功时返回 `ExploredChanges`。两种搜索都没有结果时返回 `RecheckedOnly`，仍可读取复验变化。只有发现集参与选题。预算超限、证据错误和分支发布冲突会返回错误，不能当作没有候选。

每次调用至多发布一对探索分支，两个分支仍分别提交。若复验成功但后续探索出错，保留返回值中的 Replay，检查 Competition.Heads 中是否已有发布成功的分支。下一轮调用 `step.Replay.ExploreNext` 可继续追踪原判断。改为跟踪新假设时，显式选择 `step.Competition.Review`。业务待办和合并仍由上层控制。字段与配对预算分别作用于每次搜索，最多会执行两次选题。

### 中断后重试同一轮探索

`Run` 和 `ExploreNext` 会先准备两份判断，检查两个分支名，再将每个新名字直接指向对应判断的提交。不同分支头仍各自使用 CAS，不能保证两个名字同时可见。若第二个名字预先已被占用，预检会阻止第一个名字发布。若写入中途失败，Heads 只包含已确认的结果。

默认遇到同名分支返回 `branch.ErrStale`。重试时可设置 `search.ReuseExact = true`，使用原来的起点、输入、身份、前缀和判断键重新调用同一方法。内核重新计算候选，只复用提交 ID 完全相同的分支，继续创建尚未发布的分支。分支已被编辑、提交不匹配或只指向基线时仍返回冲突，不覆盖已有数据。此选项不跳过验证，不自动接受需要人工复核的计划。

底层可调用 `root.PublishForks(ctx, plans, reuseExact)`，要求所有计划都在同一个 root 句柄上生成。返回的分支切片按输入顺序排列。发生写入错误时返回已确认的前缀。

### 从检查点继续选择探索方向

上层保存 `id, err := step.Replay.SaveCheckpoint(ctx, db)` 后，可在下次获得新证据时调用 `semantic.ResumeExploration(ctx, db, id, root, search, actor, prefix, key, rules...)`。使用同一归档中新证据上的干净起点。内核校验检查点、证据和判断，直接用已打开的旧快照计算变化，省去旧分歧分组和第二次打开旧快照。显式提供的 Since 必须匹配检查点。原分支头无需保留，但归档中的证据和判断仍需保留。

恢复后沿原假设复验，按 ExploreNext 的规则优先探索新反例。新分支仍是待验证的候选。保存 Replay 会继续追踪原假设，如需追踪新候选可从 Competition.Review 继续。调用方需重新提供探索参数、预算和发布选项，检查点不保存调度策略。

### 上层待办漏收多轮反例时补读

首次订阅时用 `cursor, err := review.Revisions()` 记录当前比较的完整版本。重启后在打开的检查点或最新 Replay 上调用 `rounds, err := review.CounterexampleHistory(ctx, cursor, maxRounds)`。结果从旧到新排列，不包含游标自身。每轮检查 From 与已处理游标一致，按 Updates 中的记录键和左右假设分别更新待办，将 To 与处理结果一起持久化。已追平时返回空列表。没有反例变化的轮次仍有 From 和 To，允许游标前进。

同一快照可以再次出现，必须保留两侧及可选基线判断的版本。补读只沿保存的父链回溯，能重现中途出现又撤回的反例。只有发现集的反例状态切换进入 Updates。Unknown 或 UnconfirmedAbsence 需要后续核查，撤回不等于获得支持。独立留出验证不参与这份待办流。

maxRounds 是正整数，限制回溯轮数。超限返回 `semantic.ErrReplayLimit`，可增加预算或从较早的中间检查点分段读取。取消、归档读取失败或游标不在已查完的父链上时也不会返回部分结果。历史读取需要保留归档，可能逐轮扫描记录，预算不限制单轮记录数。

同一轮回溯只打开一次父证据快照。Target 先读取并校验快照，Source 和可选 Base 各自读取父判断，通过 `PreviousOn` 复用这份证据。每条判断仍须匹配自身记录中的快照 ID、假设、策略和范围。快照不一致时整轮失败。复用只覆盖当轮证据读取，各侧判断仍分别验证和统计。

### 变化探索中的文本字段预算

设置 Since 并自动推断 schema 时，普通变化探索会优先保留在本轮可排序记录中出现的触发词。即使只有结构化结果发生变化，与它对齐的原文也会参与选词。候选仍需通过全发现集的文档数和对照条件。先选目标字段，复用其位图找出同一条变化记录上同时有明确肯定和否定结果的样本。若触发侧原文未变，内核按本轮选出的字段定义读取旧快照。当前参与分歧的结果若全部与过去相同，这条记录不能产生新分歧。优先保留其余可能产生新分歧的样本中的词，避免仅有无关字段更新的旧分歧挤掉新线索。原文变化、此前未对齐、结果从未知变为已知时仍可参与优先选词，最终分类以完整复验为准。没有找到这样的样本或位图超出预算时，仍优先使用全部可排序变化记录中的词。

当候选词超过名额时，内核为覆盖最多不同优先样本的词保留一个位置。同一条记录中的重复词和同一路径数组内的重复元素只计一次。同分时沿用原有频率及嵌套字段轮换顺序，其余位置仍按该顺序先选命中优先样本的词，再补足其他候选。留出集不参与选词。覆盖更多记录只能说明值得检验，关联强度和反例数另行计算。

该优先级只影响预算不足时的新候选。显式 schema、已归档判断及沿既有反例寻找替代预测的 Focus 保持原定义。触发词命中只表示值得检查，发布竞争分支仍需要实际观测到新增或反向分歧。

### 变化窗口中的结构化字段选择

普通 Since 探索在有可排序的发现集记录、自动推断的目标字段超过预算且至少有两个名额时，会检查高频字段在同一条变化记录上是否出现明确相反的观测。若预算内存在可能新增或反向的分歧，保留原选择。如果没有分歧，或分歧都已在相同原文和旧结果中出现，内核从名额之外按频率顺序寻找首个能与前面字段形成分歧的字段。只试一组替代方案，按同样的旧快照检查后仍无新线索则保留原字段。字段数和配对预算保持不变。未找到线索不能排除其他低频字段间存在依赖。

每条变化记录占一个位，分别记录肯定和否定观测。不同记录的相反值不会拼成分歧。缺失和不完整数组不能证明未命中。每 64 条记录组成一块，跨块仍按全局字段顺序选取，只有同一块的同一位才能配对。

位图按需分配。每张位图首块之外的额外块总数、候选字段数乘以额外块数，两项分别受 Vocabulary.MaxDistinct 限制。任一超出时，整个窗口沿用原频率排序，不按局部样本选取。此步骤只用于分配字段名额，后续仍需检查关联、前提命中和相对旧证据的分歧变化。显式 schema 和 Focus 不经过此步骤。

### 最强关联缺少观测时的备选比较

普通探索先比较各触发条件下的最强正关联与其余预测。若所有主比较都没有合格的分歧，设置 Since 时先找出本次变化中同一条记录上同时有明确肯定与否定结果的发现集样本。对每个预测，只统计其中条件成立且该预测结果明确的记录，覆盖更多此类记录的预测优先。只有单个观测、结果一致、条件未触发或属于留出集的记录均不增加这个计数。此处仅用已解码的目标字段筛选，最终仍需确认两侧预测都满足关联要求并构成新分歧。

窗口覆盖相同或没有设置 Since 时，内核优先选择在全发现集中条件成立时有更多明确观测的备选参照。支持和反例都算已观测，缺失不计。若多个候选都比原参照覆盖更多触发记录，先取覆盖最多的，再按全发现集缺失数升序、关联强度降序选择。若没有候选改善触发记录的覆盖，仍可使用全发现集缺失更少的预测作为参照。只有发现集参与选择，两侧都必须有明确且相反的观测。Since 仍要求新增或反向分歧，ExploreNext 仍排除已测的原假设对。

每个条件最多增加一个参照，主比较和备选比较在同一遍扫描中计数。只发布获选的一对分支。上层可读取 `Competition.CoverageFallback` 判断是否使用了备选参照。Focus 保留原来受反例挑战的预测，不走此路径。该选择没有穷举所有预测对，仍可能漏掉两个参照都缺失的记录。

本机 Git 回放可设置 `KF_AUTO_FACTS=grouped`，同时提供完整文件列表和按变更类型分组的可选路径数组。未出现的分组保持缺失，方便检查动态字段的观测范围。


`belief.Miner.ObserveAlignedContrasts` 在同一趟发现扫描中把按记录键对齐的两侧属性交给回调。任一侧都可能为空。属性表仅供回调期间读取，扫描失败时应丢弃已累计的统计。普通 Since 探索借此计算变化窗口覆盖，不需要再次读取快照，额外计数项受 MaxPairs 限制。

### 区分新增分歧与判断反转

使用 Since 时，`Competition.Origins` 根据同一套冻结的字段定义回看旧快照。六项互斥，合计等于 NewDisagreements。初次探索没有比较基线，六项均为零。统计仅解释获选预测对的发现集分歧，不改变排名、留出验证或反例待办。

| 字段 | 旧证据 |
| --- | --- |
| PreviouslyUnaligned | 至少一份完整来源确认缺少对应记录 |
| UncertainAlignment | 缺少对应记录，但缺记录的来源都不完整 |
| Unknown | 两侧记录都在，无法确定触发条件，或条件成立但缺少明确结果 |
| Activated | 条件原来明确不成立 |
| Split | 条件原来成立，两项预测结果明确一致 |
| Reversed | 条件原来成立，两项预测结果明确相反，且方向与当前相反 |

旧记录缺失或字段后来补齐，都不足以证明原判断反转。上层可用 Reversed 区分需要追查方向变化的分歧。该计数描述两项预测在记录上的观测变化，不表示已推翻整体假设。

### 按分歧来源抽查证据

`Competition.OriginExamples` 为 Origins 中每个非零类别保留一个发现集记录键，同类取按键排序的第一个。原来的 ExampleKey 仍指向整轮首个入选样本。样本在本轮计数时选定，无需重新扫描，也不会把留出记录加入探索。

```go
keys := trial.OriginExamples.Keys()
if len(keys) > 0 {
    traces, err := trial.Review.ExplainCases(ctx, keys)
    if err != nil {
        return err
    }
    // traces[i] 是 keys[i] 在当前冻结快照上两条预测的证据。
    _ = traces
}
```

Keys 依次返回反转、首次分歧、条件触发、原先未对齐、原观测未知和原对齐不确定的样本，跳过空类别。首次探索没有旧快照，返回空列表。分类依据来自前后两份快照，ExplainCases 展示的是当前证据。若要复查旧数据，请保留 PriorSnapshot 对应的证据归档。

### 同时查看变化前后的样本证据

对设置了 Since 且成功发布竞争分支的结果调用 `traces, err := trial.ExplainOrigins(ctx, db)`。返回顺序与原始 OriginExamples.Keys() 一致。每个样本的 Current 包含当前两侧的判断与证据。PriorSnapshot 和 PriorPins 标识旧快照及已有的输入记录，Missing 列出确认缺失的来源，Unconfirmed 列出覆盖不完整而无法确认缺失的来源。

两侧记录都存在时，PriorTrigger 展示按本次冻结规则从旧记录读出的条件。仅在条件明确成立时读取 PriorLeader 和 PriorChallenger，空指针不能解释为否定。旧观测是用当前规则回看旧证据的结果，不能据此声称旧版本曾发布相应判断。

调用只读一次旧快照清单，不移动分支或发布判断。调用方需要保留原始 Competition 句柄和旧证据归档。编辑公开报告不会改变选中的样本。初次探索没有旧快照，调用返回 belief.ErrInvalid。归档读取失败或取消时不返回部分结果。观测可能包含原文片段。

### 重启后复查分歧样本

在 Since 探索成功后调用 `id, err := trial.SaveOriginCheckpoint(ctx, db)`，由上层持久化返回的 ID。检查点记录两份快照和当前判断的引用、冻结的 schema 以及各类样本键。保存前先在目标归档重建证据。相同输入重复保存返回同一个 ID。检查点不复制原文片段，仍需保留证据和判断归档。

重启后调用 `report, err := semantic.OpenOriginCheckpoint(ctx, db, id)`。按 `report.Examples.Keys()` 的顺序读取 `report.Traces`。内核校验归档内容和两侧判断，重新检查每个样本的当前分歧和旧观测分类。读取不依赖原 Competition 句柄或当前分支头。取消、档案缺失或样本分类不一致时整批失败。

检查点不保存全部发现集分歧、选题排名或待办进度。

### 从新选中的假设开始第一次复验

假设 A 到 B 的变化促使数据库在 B 上选出一对新假设。上层决定跟踪这一对时，可立即保存 `trial.SaveOriginCheckpoint(ctx, db)` 返回的 ID。即使在第一次复验前重启，也能在 C 到来后调用 `step, err := semantic.ResumeOriginExploration(ctx, db, id, rootC, search, actor, prefix, key, rules...)`。

恢复时先校验 A、B 和分歧样本，再以 B 作为基线复验 C 上的完整记录集，优先从新反例继续选题。请使用同一归档中基于 C 的干净起点，重新提供搜索参数和发布前缀。Since 可留空，显式提供时必须匹配 B，不能沿用选题时的 A。Focus 由内核计算。

继续跟踪同一对假设时，保存 `step.Replay.SaveCheckpoint(ctx, db)` 的结果，下一轮交给 ResumeExploration。若要改为跟踪本轮新选中的一对，则保存 `step.Competition.SaveOriginCheckpoint(ctx, db)` 的结果。两种 ID 不能互换，只有成功产生新竞争分支后才能保存该轮的分歧检查点。

### 让数据库选择下一轮复验对象

成功取得 ExplorationStep 后，调用 `decision, err := step.NextStudy()` 查看选择，或直接调用 `step.ExploreNext(ctx, db, nextRoot, search, actor, prefix, key, rules...)` 让内核沿选定的两项判断继续。使用同一归档的新证据和干净起点，通常留空 Since。Revisions 标识将要跟踪的版本。选择在本轮返回前固定，编辑公开报告不会改变下一轮的复验对象。失败的探索没有可用的自动选择。

仅当本轮沿新反例找到了竞争预测，且 NewMatches 严格大于 PriorSupport.Contradicts 与 PriorSupport.Unknown 之和，FollowChallenge 才为真。NewMatches 统计新预测命中的新增反例，后两项统计原参照获得支持、但新预测明确失败或缺少观测的发现集记录。两者相等、没有新候选、或仅发现其他条件下的变化时，继续复验原来的一对。选择不使用留出集。

这是一次探索预算分配。竞争预测可能更换了目标字段，命中新反例不能证明修复了原判断。内核不会因此合并分支、改写原判断或关闭业务待办。若要始终追踪原有判断，继续调用 `step.Replay.ExploreNext`。跨进程接续时可以使用下方的统一检查点。每次只自动推进一对判断。

### 用一个检查点保存自动探索选择

成功完成一轮探索后，调用 `id, err := step.SaveStudyCheckpoint(ctx, db)`。保存成功后上层只需要记录这个 ID。内核先保存原判断复验检查点和可选的竞争分歧检查点，再写入选择记录。写入中断可能留下可复用的子记录，重试同一轮可取得相同 ID。公开报告的编辑不会改变保存的选择。

重启后调用 `step, err := semantic.ResumeStudy(ctx, db, id, nextRoot, search, actor, prefix, key, rules...)`。使用同一归档中的新证据和干净起点。内核读取原选择，验证选中的子检查点和具体判断版本，再沿该路径继续。证据丢失时返回错误，不自动切换到另一条路径。每次成功后保存新的检查点。

如需审计，`semantic.OpenStudyCheckpoint(ctx, db, id)` 只读取选择记录。ReplayID 始终指向原判断的复验结果，OriginID 在存在新竞争假设时指向分歧样本。两条路径都能独立复查，即使本轮没有选中。仍需保留原始证据和判断归档。检查点不包含调度配置，不会自动合并或推进业务待办。

### 跨假设切换追溯自动选择

从空白研究开始时，`pair, progress, err := search.FollowExploration(ctx, db, root, actor, prefix, key, next, observer)` 可以用同一条分支流完成选题和持续复验。上层只需提供有序的干净分支和独立前缀。`semantic.ExplorationObserver` 的三个回调都可省略。等待证据时调用 `Waiting`，首对假设验证并发布后调用一次 `Started`，此后每次保存复验检查点后调用 `Advanced`。回调报错会停止读取，已发布的结果保留。

流正常结束时，`pair == nil` 表示仍在等待证据。选中首对假设不产生虚假的复验记录。只有选中后出现不同快照才生成首个研究检查点，包括仅留出样本变化的情况。内核在调用 `Started` 前保存初始检查点。上层应记录 `pair.InitialID`。首轮复验前发生中断时，可调用 `search.FollowInitial(ctx, db, pair.InitialID, actor, prefix, key, next, accept)`，直接从首对假设之后的快照流续接。内核从归档核对原始证据、字段定义、两侧判断和发现集分歧样本，不依赖当前分支头，也不会再次调用 `Started`。若首轮分支可能已部分发布，可使用 `ReuseExact` 重试。初始检查点与复验记录分开存储，不能互换 ID。拿到非空 `progress.ID` 后，使用原前缀和 `FollowStudy` 续接。

已有研究检查点时，可以调用 `progress, err := search.FollowStudy(ctx, db, id, actor, prefix, key, next, accept)` 连续复验。传入同一归档的干净分支流，`next(ctx)` 返回 `nil, nil` 表示结束。内核跳过相邻重复快照。仅留出样本变化也会复验和保存，留出样本不参与选题。每轮沿检查点选中的判断推进，先保存带父记录的新检查点，再调用可选的 `accept(progress) error`。下一轮从已保存的选择恢复。调用方不设置 `Since` 或 `Focus`。

为流预留独立的分支前缀。分支名包含父检查点和当前快照 ID。中断后可用 `ReuseExact` 重试相同输入。首次载入成功后，`progress.ID` 指向最近保存的检查点，`progress.Step` 表示最近尝试的一轮。若发布失败，检查该轮的 `Competition.Heads`。回调失败不会回滚检查点，上层可按检查点 ID 补处理；从该 ID 继续时不会重发回调。数据源负责按序供给快照并响应取消。

通过 ResumeStudy 得到的新一轮结果在保存时自动记录 ParentID。若使用内存中的 `step.ExploreNext` 连续推进，调用 `next.SaveStudyCheckpointAfter(ctx, db, parentID)` 显式连接上轮已保存的选择。内核检查上轮选定的快照、两侧判断和可选基线是否正是本轮复验的直接父版本。即使两个分支共享同一快照，也不能把沿未选路径生成的复验接到这个选择后面。内存推进后直接调用 SaveStudyCheckpoint 会开始一条独立记录链。

用 `semantic.StudyHistory(ctx, db, latestID, afterID, maxRounds)` 从旧到新读取选择记录，包含 latestID，排除上次处理的 afterID。传入空 afterID 时回溯到首个无父记录的检查点，旧版检查点也可作为起点。maxRounds 限制返回轮数，超限返回 ErrReplayLimit。游标不在已查完的父链上、记录丢失或读取取消时不返回部分结果。

这份历史只读取选择记录。上层可根据每轮的 ReplayID 复查原判断的反例变化，根据 OriginID 查看当时提出的竞争假设。切换假设后，仍应按对应的判断版本分别处理待办。

### 跨假设补读反例待办

上层离线期间，即使数据库改为跟踪其他假设，也能调用 `semantic.StudyCounterexampleHistory(ctx, db, latestID, afterID, maxRounds)` 一次补读。区间和返回顺序与 StudyHistory 相同。每轮 Updates 来自本轮实际复验的两项判断，From 和 To 标明它们的前后版本。Decision.Revisions 标明下一轮要跟踪的版本。发生切换时，两者的区别尤其重要。

更新待办时将 Left 对应到 TargetHypothesis，Right 对应到 SourceHypothesis。在同一业务范围内按假设 ID 和记录键区分待办，不能只按左右位置或记录键合并。切换本身不关闭旧待办，也不等于原反例已消失。新假设首次入选时的既有反例不算一次复验变化。留出集不进入这份变化列表。Unknown 和未确认缺失仍须单独处理。

上层应在处理完一轮后连同结果保存该轮 ID，无变化的轮次也要推进游标。内核检查每轮复验的直接父版本是否匹配上轮选定的判断。连续跟踪时复用上一轮判断，切换时从本轮复验的父版本重新读取。预算限制轮数，不限制单轮扫描量。所需复验归档缺失、游标错位或超限时不返回部分结果。

### 首次接入或切换假设时补齐已有反例

在 `FollowExploration` 的 `Started` 回调中或进程恢复后，用 `semantic.OpenInitialCounterexamples(ctx, db, pair.InitialID)` 打开首对假设的只读视图。在首次复验前即可用 `Page` 列出已有反例，用 `PlanDiscoveryRefresh` 单独规划缺失证据。按同一预算调用首轮 `Replay.ReviewRefresh` 时要设置 `DiscoveryOnly: true`。初始视图的分页游标绑定 `InitialID`，不能传给后续研究检查点。初始 ID 也不能用作历史查询的起点，首次读取复验历史时传空游标。

StudyCounterexampleHistory 只返回发生过的状态变化。新选中的预测可能在第一次复验前就存在反例。上层可以调用 `view, err := semantic.OpenStudyCounterexamples(ctx, db, studyID)` 打开该轮选定的判断，独立于当前分支头。

只保留了最新研究 ID 时，调用 `baseline, rounds, err := semantic.OpenStudyDiscovery(ctx, db, latest, maxRounds, budget)`。内核复用首次复验的父判断，返回起始视图和按时间顺序排列的完整发现集变化，无需原来的 `InitialID`。先分页读取起始反例和补证清单，再处理各轮变化。若某轮切换假设，读取该轮的 `Switch` 补齐新判断已有的反例和补证请求。超出轮数上限或复验链缺失时，两项结果均为空。

若研究链从中途开始，起始视图对应这条链首轮复验之前的状态。起始视图的分页游标只在同一条链的起点复用，追加轮次后仍有效。不要将游标中的 `StudyID` 当成检查点 ID。只需增量时继续使用 `StudyDiscoveryHistory`。

首次传入空游标 `semantic.StudyCounterexampleCursor{}`，调用 `page, err := view.Page(ctx, cursor, limit)`。按记录键顺序处理 Cases，下一页传入 page.Next。Next 为零值时结束。游标绑定检查点，进程重启后可用同一 ID 重新打开再接续。换到另一检查点时从空游标开始。复用同一视图不重复打开快照，limit 只限制返回记录数，反例稀疏时可能扫描较多记录。

每条发现记录最多出现一次，Verdicts.Left 对应 TargetHypothesis，Right 对应 SourceHypothesis。仅对明确为 Contradicts 的一侧按假设 ID 和记录键创建或更新待办。两侧都失败时保留两项判断。留出集不参与，DomainComplete 只描述主数据源的记录覆盖。缺失、未出现和切换假设都不能作为关闭旧待办的依据。

处理完整个快照后再从该轮 ID 补读历史。`OpenStudyDiscovery` 和 `StudyDiscoveryHistory` 在每个 `FollowChallenge` 为真的轮次返回 `Switch`。先按原判断处理 `Updates` 和 `Refresh`，再按 `Switch.Predictions` 中的假设 ID 登记新判断。切换本身不会关闭旧待办。

`Switch.Counterexamples` 是新判断已有反例的第一页，`Switch.Refresh` 是新补证计划，各自最多返回 `budget` 条。反例游标非空时，用该轮 ID 打开 `OpenStudyCounterexamples` 并传入 `Switch.Counterexamples.Next` 续读。查看 `Switch.RefreshTotal` 获取按来源与记录键去重的补证总数。若 `Switch.RefreshNext` 非零，用同一视图调用 `view.RefreshPage(ctx, round.Switch.RefreshNext, limit)` 直接接着读取，无需重复处理首批。切换时会额外核实候选的来源快照和判断版本，所需归档缺失时整次查询返回错误。

### 批量核对待处理的反例

上层登记待办时保存假设 ID 和发现集样本键，例如目标侧使用
`semantic.StudyCaseRef{Hypothesis: page.TargetHypothesis, Key: key}`，来源侧使用
`page.SourceHypothesis`。复验后在新选定的视图上调用 `view.Reconcile(ctx, pending)`。
同一批结果来自同一快照，保留输入顺序和重复项。无效引用或留出集键会使整批失败。

反例从矛盾变成未知后，后续补证可能让判断从未知变成支持。这一步不会再触发反例进出事件，
因此上层应保留未决引用并核对当前状态。

- `present` 时读取 Verdict，区分支持、矛盾、未知和范围外。
- `absent` 表示完整样本域中查无此键。域不完整时返回 `unconfirmed`。
- `untracked` 表示当前选中的两个假设均不匹配。冻结的 schema 改变也可能改变假设 ID。
  保留旧引用供复核，不能据此自动结单。

需要向 AI 解释判断依据时，在同一视图调用 `view.ExplainPending(ctx, pending)`。
返回顺序和状态与 `Reconcile` 一致。只有 `present` 项带有对应假设的 `Trace`。
用 `Trace.Witness.Pins` 定位证据，结合 `If` 和 `Then` 查看预期、提取方式与实际观察。
`Then == nil` 表示未执行后件，`Then != nil && Then.Observed == nil` 表示执行了但缺少观测。
后续补证不会改写旧视图的解释。解释可能含原文片段，仅同步状态时使用 `Reconcile`。

### 核对选定分支的留出表现

在 `OpenStudyCounterexamples` 返回的视图上调用 `report, err := view.Verification(ctx)`。
接口读取检查点实际选中的两项判断，包括刚切换、尚未进行下一次复验的分支。
`Revisions` 和两侧假设 ID 用于定位版本，`Target` 与 `Source` 分别给出各自的验证结果。

`report.Pairs` 按左侧 Target、右侧 Source 的判定组合汇总，每组分别给出发现集
`Discovery` 和留出集 `Validation` 的条数。仅 `group.Verdicts.Opposed()` 为真的组
表示一边支持、另一边矛盾。双方都矛盾说明两条预测均遇到反例，不能据此选出胜者。
未知与范围外独立保留。解读时还需检查样本覆盖和各侧的验证状态。

每次调用遍历一次已固定的样本域，不重新打开快照，不返回样本键或原文。
统计供选定分支后的审查使用。内核不会把留出记录加入反例待办或用这些统计选题。

### 查看实际验证的假设

调用 `defs, err := view.Predictions()` 可读取检查点选定的两条规则。即使反例页为空，
也可以向上层 AI 说明每条规则如何解释原文和结构化字段。直接审查实验时可调用
`review.Predictions()`。两者均返回值副本，不需要样本键，也不扫描样本域。

- `defs.Target` 和 `defs.Source` 分别对应验证报告的左右两侧。跨报告比较前先核对 `Revisions`。
- `Rule.If` 和 `Rule.Then` 给出数据源、字段名与期望值。
  `Condition` 和 `Outcome` 给出相应的提取定义，包括 JSON 路径、文本模式和数组条件。
  `Policy` 给出验证所需的最低样本数。
- 接口只返回规则引用的字段定义。模式和期望值可能含有业务词汇。
  追踪待办时仍使用 `Hypothesis` 标识，不能仅凭字段名或相同的提取模式合并两条历史记录。

### 跨 schema 核对同一份证据上的待办

切换探索分支后，冻结的字段集合变化可能使原规则获得新的假设 ID。
如果需要检查旧待办与选定规则之间的关系，可读取本轮原分支的复验结果。

```go
record, err := semantic.OpenStudyCheckpoint(ctx, db, id)
if err != nil { return err }
original, err := semantic.OpenReplayCheckpoint(ctx, db, record.ReplayID, 0)
if err != nil { return err }
links, err := view.MatchPending(ctx, original, pending)
if err != nil { return err }
```

这里的 `view` 来自同一检查点。原分支复验和选定分支必须使用同一个快照。
接口保留输入顺序和重复项，整批拒绝留出集引用。精确 ID 命中时沿用 `Reconcile` 的结果。
只有原 ID 不在选定分支时，才按数据源、期望值、触发与结果字段的完整提取定义和验证策略寻找唯一匹配。
两边还必须都有该样本且判定一致。仅字段别名不同不影响比较。

`Original` 保留原引用。若 `Selected.Hypothesis` 不同，上层可用 `Selected.StudyCaseRef`
读取新分支上的解释。该建议只针对本次样本，不证明两套 schema 等价，也不改写历史、迁移待办或自动结单。
没有可靠匹配的引用仍为 `untracked`。

### 从选定分支安排补证

使用 `plan, err := view.PlanDiscoveryRefresh(ctx, budget)` 为选定的两条规则生成补证清单。
刚切换分支时也能调用，无需等待首次复验。内核先排除留出集，再把同一数据源和样本键的需求合并，
优先返回能同时补充多项判断的记录。预算限制返回的记录数，计算时仍会检查发现集的缺失项。

每一项的 `Request` 说明要补哪条记录，`Cases[i]` 对应 `Request.Needs[i]`，
可以作为上层待办引用。用 `Verdicts` 查看两侧当前判断。字段未知时不能将它计作反例。
上层可以直接按 `Availability` 决定如何补证，分页结果也包含这个字段。

- `GapFieldUnavailable` 表示记录已在快照中，可按 `Request.Pin` 核查提取规则和字段值。
- `GapRecordAbsent` 表示该来源覆盖完整，快照中没有这条记录。
- `GapRecordUnconfirmed` 表示该来源覆盖不完整，需要先确认覆盖范围。

判断依据是 `Request.Source` 对应的快照，样本域完整也不能推断其他来源完整。
这些状态都不改变原判定。该接口只生成计划，实际采集由上层负责。

沿同一检查点调用 `ResumeStudy` 后，可用
`next.Replay.ReviewRefresh(ctx, semantic.RefreshSelection{Budget: budget, DiscoveryOnly: true})`
逐项核对旧计划。检查字段是否观测到、判定是否变化和有无剩余缺口。即使下一轮再次切换分支，
也应先核对这次复验，再从新的选定视图生成下一批计划。

复验结果的 `PreviousAvailability` 来自原请求的快照。一个请求可能对应两条假设，
每个 `Outcomes[i].RemainingAvailability` 单独按当前缺口 `Remaining.Source` 所在的来源判断。
例如记录已到达但字段仍不可用，状态会从 `GapRecordAbsent` 变为 `GapFieldUnavailable`，
此时可将待办从获取记录改为核查字段。若原字段已取得，仍需检查是否出现了另一个缺口。

没有当前缺口时 `RemainingAvailability` 为空。样本从域中消失也会返回空值，
应结合 `Withdrawn`、`UnconfirmedAbsence` 和 `Verdict` 决定如何更新待办。
历史查询的 `Refresh` 返回同样的信息。

### 恢复跨分支的补证历史

上层离线多轮后，可调用
`semantic.StudyDiscoveryHistory(ctx, db, latest, after, maxRounds, budget)`。
接口按时间顺序返回 `(after, latest]`，每轮的 `Updates` 是发现集反例变化，
`Refresh` 是针对上一份证据所缺字段的复验结果。即使 `Updates` 为空，
也要检查 `Refresh`。例如，补齐未知字段后判断转为支持，不会产生新的反例进出事件。

复验使用当轮实际检查的两条规则。发生分支切换时，下一轮从选定分支的直接父版本重建计划。
连续复验复用已核验的快照。超过轮数限制、缺少复验记录或版本关系不符时，整批失败。
处理完所有轮次后再将游标推进到 latest。

`budget` 是每轮重建计划的记录上限，必须为正数。该接口按统一预算还原应当检查的项目，
无法证明上层实际执行过采集。若历史预算发生过变化，应按预算相同的区间分别读取。

### 补证名额之外的判断变化

`StudyDiscoveryHistory` 的每轮结果还包含 `UnknownChanges`。当发现集任一侧进入或离开
`Unknown`，即使该记录没有进入补证计划，也能在历史中找到变化。若同一键同时进入或离开
`Contradicts`，则只放入 `Updates`，其中保留两侧的前后判定。两组都按键排序并排除留出集。
直接比较两对相邻判断时可使用 `belief.CompareDiscovery`。

例如两项待办同时从未知变为支持，即使预算只能安排一项补证，仍会报告两项判定变化。
`Refresh` 仅描述按预算重建的计划，可能与这些变化涉及同一条记录。上层应按假设 ID 和样本键
更新同一项待办。变为范围外或记录消失不代表获得支持，`UnconfirmedAbsence` 表示样本覆盖不足。
如果两轮判定都为未知，检查本轮的 `TargetGaps` 和 `SourceGaps`。
每侧按样本键列出首个缺失字段的变化，`Before` 和 `After` 指明旧、新数据源与字段。
例如补齐触发词后，规则首次需要读取结果字段，而结果尚未到达。上层应将原待办改为请求结果字段。
如果触发信息再次缺失，就要先补触发信息。两侧可能涉及同一个样本，按各自的假设 ID 更新。

该变化清单不受补证名额限制，排除留出记录。字段未变时不报告单纯的版本更新。
直接比较同一规则的相邻版本可调用 `miner.DiscoveryGapChanges(ctx, prior, current)`。

即使缺少的字段名不变，记录到达、撤回或来源覆盖范围变化也可能改变下一步操作。
查看 `BeforeState` 与 `AfterState` 区分三种情况。

- `GapRecordUnconfirmed` 表示来源覆盖不完整，无法确认该记录是否存在。
- `GapRecordAbsent` 表示在完整来源中查无此记录。
- `GapFieldUnavailable` 表示记录已存在，但按当前提取定义仍未取得可用字段值。

例如记录到达后仍缺所需字段，上层可把同一待办从获取整条记录改为核对字段。
这些状态只描述两轮判断均为未知的情况，不构成支持或反例。记录已存在时，
仅版本变化而缺失字段和状态都相同，不会重复报告。

### 分页读取补证清单

当排在前面的请求长期缺少证据时，采集器可以保存进度，继续检查后面的记录。
用 `queue, err := view.OpenRefreshQueue(ctx)` 打开当前研究的发现集补证清单。
检查错误后，用 `page, err := queue.Page(ctx, semantic.StudyRefreshCursor{}, limit)`
读取第一页，`limit` 为正数。每次成功处理一页后保存 `page.Next`，下次作为游标传入。
若它为零值，说明已经读完，空清单也遵循这一约定。另行保存完成状态，零值作为输入会从头开始。

`page.Total` 按来源和记录键去重计数，不含留出集。每页独立可改。
同一研究归档重新打开后可续读，换研究或游标边界不符会返回 `belief.ErrInvalid`。
打开队列时会在内存中生成并排序完整计划。用 `view.RefreshPage(ctx, cursor, limit)` 可逐页读取。同一视图首次成功生成补证清单后会缓存分组和排序结果，只为当前页填充假设 ID 和判断结果。并发读取共享排序结果，取消或失败的构建可以重试。该缓存随视图保留，空间取决于完整清单大小。重新打开视图会重新计算，同一检查点仍可续用原游标。

游标只记录读取位置，不证明已经采集或解决缺口。只复核某一页时，调用 `page, err := replay.ReviewRefreshPage(ctx, priorView, start, limit)`。传入生成补证清单时的原视图、读取该页前的游标和当时的页长。首页传零值游标。返回的 `Reviews` 对应该页的请求，`Total` 是原清单的记录数，`Next` 仍属于原视图。`From` 和 `To` 标明判断版本。

实时复验和 `OpenReplayCheckpoint` 打开的归档都支持按页复核。内核会核对两侧判断的直接父版本。切换假设后应使用该轮原判断的复验记录，不能用新假设替代。沿用同一视图时复用缓存的计划，页外请求不生成复核结果。

用 `ReviewRefresh` 复核连续处理过的前缀时，
保留原计划的快照，预算传入累计记录数。单页长度只适用于第一页。

### 跨轮复核同一页补证任务

采集结果延迟到达时，用 `pages, err := replay.RefreshPageHistory(ctx, priorView, start, limit, maxRounds)`。传入最初生成清单的视图、该页的起始游标和页长。每一页的 `From` 和请求都指向原计划，`To` 依次指向其后的判断版本。即使中途已支持的判断再次缺证或被反驳，也能看到每一轮。空页也会保留轮次。

两侧判断必须沿原版本链推进，至少经过一轮复验。按实际复验轮数设置上限，超过上限返回 `ErrReplayLimit`。缺少中间归档或判断链不匹配时不返回部分结果。切换假设后要沿原判断的复验记录查询，新假设不能接替原任务。
