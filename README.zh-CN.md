# KairosFlux

[English](README.md) · [中文文档](docs/zh-CN/README.md)

**面向动态数据与高频分支试验的 AI 原生数据库。**

KairosFlux 为 AI Agent 提供版本化工作空间，原生支持结构化记录与非结构化文本。数据可以持续变化，每次试验都能固定在一份快照上。Agent 可以创建分支、修改 Schema 或规则，逐条查看哪些判断发生了变化，并追溯原因。

| 内核能力 | Agent 可以做什么 |
| --- | --- |
| **动态 Schema** | 从文本、嵌套 JSON 和数组中推断候选特征，随数据结构变化发现跨源关联。 |
| **分支试验与修订** | 从同一份快照分叉，在各分支独立修改假设，逐条比较结果，发布前预览合并冲突。 |
| **持续验证** | 主动寻找反例，用留出数据检验判断。新证据到来后复验旧假设，沿每次修订追溯原始记录。 |

Go 内核保存原始证据和每种解释的修订历史。Agent 可以反复试验，基线保持不变。

[分支探索指南](docs/branch-exploration.zh-CN.md) · [合并审查](docs/branch-audit.zh-CN.md) · [真实数据回放](docs/reports/2026-12-29-context.md) · [Go 集成测试](workplace/auto_explore_test.go)

## 一条只改文档的提交，推翻了什么？

我们在 [KairosFlux 的一版历史](https://github.com/NeverENG/KairosFlux/tree/7cf30a2)上回放了 200 条非合并提交。数据库按提交 ID 对齐标题文本与文件变更列表，自行选出一个可以验证的假设。

> 如果提交标题包含“证据”，这次提交就会改动 Go 文件。

| 回放阶段 | 数据库看到了什么 |
| --- | --- |
| 前 160 条 | 发现集中 10 条符合前提的记录全部支持，留出集中另有 1 条支持。 |
| 后 40 条 | 找到 1 条新反例。[09eb5b3](https://github.com/NeverENG/KairosFlux/commit/09eb5b33b81435f1d5aed1d96152de5dfc42bbc8) 的标题含“证据”，却只改了 3 个 README。 |

这条反例足以推翻“每次都改 Go 文件”。两个特征仍可能相关。若文件列表缺失，内核会标记为未知，不能据此推翻判断。

## 用自己的 Git 历史试跑

需要 Go 1.26.1+ 和 Git。在仓库根目录运行，测试会读取本地历史，在临时数据库中分批回放。

```sh
KF_AUTO_REPO="$PWD" KF_AUTO_LIMIT=200 go test -count=1 -v ./workplace -run '^TestAutoExploreGit$'
```

把 `KF_AUTO_REPO` 换成另一个本地仓库的路径即可换数据。查看 `verification` 中的发现集和留出集计数，再看 `new exceptions` 后的提交 ID。当前分支的历史会影响选题和结果。数据不足时可能选不出一对竞争假设。

## Agent 可以向数据库问什么？

| 问题 | Go 内核入口 |
| --- | --- |
| 哪些变化值得重查？ | [ObserveCatalog](workplace/observe.go) 订阅目录变化。[依赖图](dependency/graph.go)跟踪规则实际读取的字段。 |
| 数据里还有哪些未声明的关系？ | [ContextSchema](semantic/context_schema.go) 描述文本与 JSON 特征。[InspectDiscovery](semantic/auto_explore.go) 在配置范围内筛选候选关系，留出样本单独验证。 |
| 两种解释在哪些记录上分歧？ | [StartExploration](semantic/auto_explore.go) 在同一证据快照上创建竞争分支。[PreviewExperimentMerge](semantic/experiment_audit.go) 在合入前展示冲突。 |
| 新证据改变了哪些判断？ | [FollowExploration](semantic/study_checkpoint.go) 按调用方提供的快照顺序复验。[RefreshPageHistory](semantic/experiment_refresh.go) 沿同一假设链追踪每批补证请求的结果。 |

应用提供数据源、对齐方式和探索预算，决定是否采纳结论或执行待办。内核负责保存证据、验证候选关系和返回补证请求。关联不代表因果。以上探索接口通过嵌入式 Go API 使用，Kair 和 Python 客户端只覆盖其中部分基础操作。

## 存储与接入

默认单机运行，使用 WAL 和 LSM，支持重启恢复、压缩和范围扫描，也可选用 Raft 和分片。业务 `SCAN` 单次最多返回 10,000 条，只查本地分片。

- `PUT_VERSIONED` 追加不可变版本，`GET_AS_OF` 按写入时间回读。普通 `PUT` 会覆盖同名键。
- `LIST_VERSIONS`、`LIST_WRITES` 和 `REPLAY_FINGERPRINT` 用于审计和回放核对。
- [超级画像示例](examples/superprofile/)将本地 Git 历史与模拟 CI 结果对齐，演示上层如何生成和撤回补验待办。[A2A 适配器](docs/zh-CN/a2a.md)提供只读查询。

### 启动服务并验证版本读写

在一个终端从服务端目录启动。仓库现有 `config/config.json` 使用相对数据路径，因此**工作目录会影响 WAL/SSTable 存放位置**；生产使用前请核对实际路径。

```sh
cd cmd/kairosflux-server
go run .
```

在另一个终端回到仓库根目录运行。

```sh
go run ./cmd/kairosflux-cli -addr 127.0.0.1:8080 put-versioned research:demo '{"idea":"v1"}' researcher
go run ./cmd/kairosflux-cli -addr 127.0.0.1:8080 put-versioned research:demo '{"idea":"v2"}' researcher
go run ./cmd/kairosflux-cli -addr 127.0.0.1:8080 list-versions research:demo
go run ./cmd/kairosflux-cli -addr 127.0.0.1:8080 fingerprint research:
```

`list-versions` 输出每版的 `write_nanos`；取其中一个纳秒时间戳作为 `get-as-of research:demo <as_of_nanos>` 的参数，可以检查该时点的可见版本。`research:demo` 只是演示键，**不是**已发布的研究过程 schema。若只想验证无网络的 Go API：

```sh
go run ./cmd/kairosflux-sample-embedded -data-dir /tmp/kairosflux-demo
```

## 文档、历史 RFC 与验证

- [双语文档索引](docs/zh-CN/README.md)与[模块地图](docs/zh-CN/modules.md)：[定位](docs/zh-CN/overview.md)、[架构](docs/zh-CN/architecture.md)、[数据模型](docs/zh-CN/data-model.md)、[运行与备份](docs/zh-CN/operations.md)、[协议入口](docs/zh-CN/protocol.md)。
- [历史 RFC 索引](docs/rfc/README.md)：保留 Kair v2、bannet 重构、时态内核 M0 与键空间分区的设计背景；**历史方案不是当前实现声明**。
- `contracts/` 是机器可读数据契约；`docs/kair/vectors*.json` 是 Go/Python 协议测试向量，不是说明文档。

```sh
go test ./...
python3 -m unittest discover -s client/python -p 'test_*.py'
```

完整运维注意事项见[运行、备份与验证](docs/zh-CN/operations.md)。

<details>
<summary>内核设计与性能报告</summary>

[通用内核设计 KFP 003](docs/proposals/003-evidence-and-profiles.md) · 事件、关系、画像与证据如何在版本化 LSM 上协作。

[证据与快照 KFP 004](docs/proposals/004-evidence-snapshots.md) · 跨源封存、离线回放、证明失效与区间摘要复用。

[持久化区间摘要 KFP 005](docs/proposals/005-persistent-summary.md) · 有序转移、SST 合并与重启恢复。

[增量依赖 KFP 006](docs/proposals/006-dependency.md) · 跟踪实际读取，按字段传播变化，恢复依赖图。

[分支与变更集 KFP 007](docs/proposals/007-branch-changeset.md) · 在同一快照上独立探索，合入前检查冲突、决策依据与组合影响。

[假设、验证与认知演进 KFP 008](docs/proposals/008-belief.md) · 跨源条件发现、留出验证、反例追溯与增量修订。

[实体与关系发现 KFP 009](docs/proposals/009-semantic-discovery.md) · 从异构键发现跨源引用，寻找能区分竞争假设的样本，按索引变化重验。

[概念、身份与求证 KFP 010](docs/proposals/010-concept-identity-inquiry.md) · 从共同引用推断角色，通过 A2A 盲询复核不同标识空间中的身份映射。

[语义体系与自主调查 KFP 011](docs/proposals/011-ontology-investigation.md) · 发现 Agent 能力，按证据缺口调查业务角色，并在来源修订后重新判断。

[语义索引 KFP 012](docs/proposals/012-semantic-index.md) · 写入时维护行签名，按位列跳过无关块，核对版本指针并复用未变表前缀。

| 主题 | 说明 |
| --- | --- |
| [单并发尾延迟与混合压测](docs/reports/2026-12-28-mixed-execution.md) | 千万词项六轮配对，分别测量单并发、持续写入和后台合并期间的调查 P99。 |
| [调查路径规划与共享求证](docs/proposals/023-shared-investigation.md) | 在固定授权范围内复用已验证的证据，独立判断每个问题。[A2A 与千万词项对照](docs/reports/2026-12-28-shared-investigation.md) · [低复用与冷启动六轮实测](docs/reports/2026-12-28-adaptive-execution.md) |
| [语义缓冲池与自适应批读](docs/proposals/022-semantic-buffer-pool.md) | 同一代批读，跨代共享未变化统计页。[千万词项并发对照](docs/reports/2026-12-28-semantic-buffer.md) |
| [持久化可达性与按需语义存储](docs/proposals/021-persistent-reachability.md) | 恢复检查点后追赶目录变更，按路径读取词频。[千万词项冷启动对照](docs/reports/2026-12-28-lazy-recovery.md) |
| [增量语义存储](docs/proposals/020-incremental-semantic-storage.md) | 按词项更新统计路径，增量维护目录可达性。[千万词项实测](docs/reports/2026-12-28-incremental-storage.md) |
| [语义压缩](docs/proposals/019-semantic-compaction.md) | 按快照和分支保留历史目录，跨代共享高基数统计页，在 LSM 合并后回收不可达块 |
| [持久化语义目录](docs/proposals/018-persistent-semantic-catalog.md) | 直接读取已发布认知，恢复调查与依赖图，按词项变化修订跨源候选关系 |
| [Workplace 原生语义索引](docs/proposals/017-workplace-index.md) | 多空间共享同一 LSM，分区检索、发现未知键族并按读依赖传播认知变化 |
| [Workplace 工作空间](docs/proposals/016-workplace.md) | 用户显式创建，在同一引擎中隔离本地版本源、证据、分支、订阅和 Agent 消费进度 |
| [绑定索引与动态画像订阅](docs/proposals/015-cognitive-index.md) | 新会员自动入订、未知订单逐版追赶、身份改绑局部复核与百万订阅实测 |
| [语义订阅与身份重新调查](docs/proposals/014-semantic-subscriptions.md) | 按语义条件发现新键与退出项，身份来源修订后重新验证归属并通知 Agent |
| [持续认知与画像撤回](docs/proposals/013-continuous-evolution.md) | 单机版本写入驱动证据追赶、画像增量修订与 A2A 主动通知，支持离线补收 |

</details>
