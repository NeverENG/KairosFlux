# PR 复核样例

在项目根目录执行以下命令。需要 gh 已登录并可读 NeverENG/KairosFlux。

```sh
repo=NeverENG/KairosFlux
base=$(gh api "repos/$repo/commits/main" --jq .sha)
gh pr list -R "$repo" --base main --json headRefOid,files \
  --jq "{Base:\"$base\",Changes:map(select((.files|length)<=4 and (.files|length)>0 and all(.files[]; .changeType==\"MODIFIED\")) | {Head:.headRefOid,Paths:[.files[].path]})}" |
  go run ./examples/prreview
```

桌面端传入同次查询的主分支版本、PR 头版本与完整修改路径。适配器用只读 GraphQL 查询两边固定版本的 Git 对象，写入临时嵌入式引擎，用 Evidence 固定来源和 Snapshot，用 Dependency 记录每项判断实际读过的对象。按 PR 头版本返回建议。每次重新求值，不跨进程缓存图。应用保留结论，明确的评审请求、指派和要求修改优先于收起建议。没有可验证依据时不返回建议。

## 2026-12-28 实测

主分支 079dc6d5e47301c44c95ca9be08112dd1dc93689。两次同步均为 5 条 PR、3 条收起、2 条保留。只读，无合入或关闭操作。

| PR | 对照依据 | 建议 |
|---|---|---|
| #37 | raft/raft_persist.go、raft_replication.go、raft_election.go 已有增量持久化和单节点选举。service/fsm.go 还会读版本指针 | 复核旧补丁是否可以关闭 |
| #27 | ci.yml 的 setup-go 仍为 v5，提案有四个 v6 引用，现只需检查一个位置 | 决定是否单独升级 |
| #35 | 旧连接实现改为取消感知的发送。现有 kairnet/transport/connection.go 的两条发送路径均使用 send | 核心行为已有替代，收起 |
| #45 | 6383323 的工作流与提案 blob 相同，bcb8174 后移除 | 目标不在，收起 |
| #26 | 7d434ba 删除 security.yml，当前目录无该文件 | 旧升级失去目标，未证明已升级 |

另外在该 main 的独立归档中运行六项测试，均通过且没有跳过。

```sh
go test -race -count=1 -v ./kairnet/transport ./raft -run 'Test(ClosedWriterRejectsFrames|PersistAfterElection|PersistAfterAppendEntry|PersistenceTermAndVotedFor|PersistenceLog|LeaderAppendsLog)$'
```

文件相同用 Git blob 比对。对移动的连接实现和已删除的两份工作流，规则使用本次人工复核过的 Git 对象 ID，删除还需要目录证据。Raft 和 setup-go 用特定代码特征提示人工判断。测试佐证本次调查，不随客户端运行。此样例无法证明一般程序等价，也不应作为自动合并依据。
