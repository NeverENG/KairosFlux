# 用 A2A 查询因子研究证据

这是一个可独立启动的只读入口。它通过 Kair v2 连接已经运行的 KairosFlux，不打开第二份 WAL。通用 [a2a 包](../../a2a/handler.go) 只依赖 Go 标准库，技能由调用方传入。示例命令注册了 [factor.evidence](../../skills/quant/factor.go)。

## 本地体验

以下命令在仓库根目录执行。先按 [README](../../README.zh-CN.md) 启动单机服务，确认 Kair v2 地址。另开终端运行适配器。

```sh
go run ./cmd/kairosflux-a2a -addr 127.0.0.1:8080 -port 18080
```

仅供可信本机使用。绑定 IPv4 回环，仅接受对应的 127.0.0.1:端口 Host，拒绝带 Origin 的浏览器请求。未实现用户鉴权、租户隔离或 TLS。同机进程可以读取已暴露的技能，勿转发到公网。技能只调用读接口，底层 Kair 服务仍需独立保护。

在第三个终端读取 Agent Card，然后发送同步消息。发现成功仅代表适配器已启动，首次技能调用才连接数据库。

```sh
curl -sS http://127.0.0.1:18080/.well-known/agent-card.json

curl -sS http://127.0.0.1:18080/message:send \
  -H 'A2A-Version: 1.0' -H 'Content-Type: application/a2a+json' \
  -d '{"message":{"messageId":"demo-1","role":"ROLE_USER","parts":[{"data":{"skill":"factor.evidence","input":{"factor":"momentum_20d"}}}]}}'
```

如果目标库没有显式证据边，会返回 unknown。要体验 linked，可以在**独立测试库**用以下命令写入两条合成记录，再运行上面的查询。命令会追加不可变数据，不要用于生产库。单独导入 QuantBrew registry 不会自动推断因子关联。

```sh
go run ./cmd/kairosflux-cli -addr 127.0.0.1:8080 put-versioned strategy:index:demo001 '{"verdict":{"fingerprint":"demo001","hypothesis_summary":"synthetic momentum example","level":"fixture"}}' engine
go run ./cmd/kairosflux-cli -addr 127.0.0.1:8080 put-versioned evidence:factor:momentum_20d:demo001 '{"from":"momentum_20d","to":"demo001"}' engine
```

也可在独立虚拟环境中使用 [Python A2A SDK 示例](../../client/python/examples/a2a_skill.py)。Go 服务和已有 Python 客户端均不依赖该 SDK。

```sh
python3.14 -m venv /tmp/kairosflux-a2a-client
/tmp/kairosflux-a2a-client/bin/python -m pip install a2a-sdk==1.4.1
/tmp/kairosflux-a2a-client/bin/python client/python/examples/a2a_skill.py factor.evidence '{"factor":"momentum_20d"}'
```

## 如何解释返回值

读取 message.parts[0].data。可选字段 asOfNanos 是正十进制字符串，使用写入时刻的 Unix 纳秒数，避免 JSON 浮点精度损失。默认使用适配器当前时间，不接受未来时刻。experimentAsOf 来自实验记录，两者含义不同。因子名和关联指纹均限 256 字节，不能包含冒号、换行、NUL 或两端空白。

| coverage | 含义 |
| --- | --- |
| unknown | 在给定写入时点没有查到显式关联，不能据此判断是否做过研究 |
| partial | 存在缺失的实验记录，或关联超过 32 条。检查 found、linkCount 和 truncated |
| linked | 可见的关联都找到了对应实验。仅说明引用可解析，不代表实验通过、因子有效或获得批准 |

按指纹排序，最多读取前 32 份实验，关联枚举仍使用现有 LIST_WRITES 全前缀扫描，适用于小规模本地研究。跨请求使用同一时间上界，未提供全局事务快照。发现无效关联、指纹不匹配或后端出错时返回错误。假设文本来自外部写入，消费方应视为数据。返回字段不含原始指标或本地文件路径字段。

## 增加其他领域的技能

使用 [A2A 1.0 HTTP+JSON](https://a2a-protocol.org/latest/specification/) 的 Agent Card 与 SendMessage 子集。每个请求只接受一个结构化 Part，最多 64 KiB。data.skill 和 data.input 是本项目的路由约定。结果以 ROLE_AGENT Message 返回，不创建 Task，不支持流、推送、任务恢复或消息去重。contextId 仅用于关联。

在自己的装配入口创建 a2a.Skill，提供 ID、Name、Description、Tags、Run，调用 a2a.NewHandler(baseURL, name, description, skills...)。Run 接收 context.Context 和 json.RawMessage，返回可编码的结果。参数错误返回 a2a.ErrInvalidInput，其他错误不会向请求方透传。回调需并发安全。当前示例只适合无副作用的读操作，增加写技能前需要定义授权、重试和幂等语义。参考 [非量化 echo 测试](../../a2a/handler_test.go) 和[本地装配](../../cmd/kairosflux-a2a/main.go)。

## 按订阅向另一个进程交付画像撤回

客服提醒 Agent 已看到一笔付款。随后两份身份依据不再一致，旧归属需要撤回。几分钟后业务重新核实，归属恢复原样。如果提醒 Agent 在这段时间离线，只拉取最新结论，就会漏掉中间的撤回。用 [changes](../../skills/changes) 可以逐次读取已经发布的变更。它是可选的 Go 技能，默认的只读因子服务没有注册它。

先用[跨进程联测](../../semantic/attribution_remote_test.go)复现。测试启动回环 HTTP 服务，另起进程，把收到的变更批次写入消费者自己的临时 KairosFlux。第一次运行在写入撤回后、确认之前退出。第二次从同一目录重开，核对重复交付并继续到恢复版本。消费进程不需要源库或身份档案的路径。

```sh
go test ./semantic -run '^TestRemoteAttribution(Scope)?$' -count=1 -v
```

### 在服务端固定权限范围

先按 [KFP 011](../proposals/011-ontology-investigation.md#多个消费者同时追赶) 绑定具有历史档案访问权限的 reader。每个消费者用一个固定的、全局唯一的订阅名，订阅名同时是该 Feed 的消费者名。变更租户、分支或业务约定时应分配新名字。对外的别名必须由应用选定，避免把真实账号、联系方式等直接写进别名。

```go
skill, err := changes.Skill(reader, "store/reminders", 128)
if err != nil {
    return nil, err
}
skill, err = a2a.Limit(skill, 8)
if err != nil {
    return nil, err
}
return a2a.NewHandler(baseURL, "billing", "付款画像变更", skill)
```

将返回的 handler 挂在已认证、只允许该消费者访问的路由。宿主负责 TLS 和授权，订阅名与回执本身不能证明调用者身份。同一订阅的读取与确认在一个实例内串行，其他订阅可独立推进。变更权限时取消 reader 的权限上下文。已经进入底层条件写的确认可能成功，需要再次读取确定进度。

### 消费者先落地再确认

```go
d, err := changes.Next(ctx, client, baseURL, "store/reminders")
if err != nil || d == nil {
    return err
}
// applyOnce 由应用实现。在同一个事务中按订阅和序号去重、撤回旧证明、
// 应用新状态。重复到达时核对同序号的批次内容一致。
if err := applyOnce(ctx, d.Batch); err != nil {
    return err
}
advanced, err := d.Ack(ctx)
if err != nil || !advanced {
    // 下一轮重新 Next。确认响应可能丢失，不能据此回滚已提交的本地效果。
    return err
}
return nil
```

| 收到的内容 | 应用动作 |
| --- | --- |
| `Withdrawn` 非空 | 撤回这个别名下对应旧证明支持的归属。新状态也在同一批内 |
| `pending` 或 `conflicting` | 阻止继续沿用旧身份判断。没有付款真值 |
| `corroborated` 且 `Value=unknown` | 身份已确认，付款依据仍不足。不能解释为未付款 |
| `Changes` 为空的有效批次 | 仍按序确认。只有 `Next` 返回 nil 且没有错误才表示当前追平 |

技能标识为 `kairosflux.attribution.changes.v1`。读取的 input 是 `{"subscription":"store/reminders","action":"next"}`，返回的 batch 内序号为十进制字符串。确认的 input 带同一订阅名、`action=ack` 和本次响应的 receipt。服务端只允许确认已发出的那一个版本，不能指定目标序号。重复、过期或实例重启前的回执不会推进新版本。多实例部署需把一次读取和确认路由到同一个实例，切换后重新读取。跨实例的最终进度依赖共享日志的条件写。

归属可能回到同一个 checkpoint，不能单用 checkpoint 去重。批次给出别名、身份状态、真值、覆盖情况、当前证明及需撤回的旧证明标识。查询原始依据仍需在获授权的档案中按 checkpoint 恢复并调用 Explain。交付至少一次，跨库副作用由消费者协调。单次读取 `changes.Next` 受服务端条数上限和 56 KiB 批次 JSON 上限约束，超限返回 `a2a.ErrResultLimit`。

### 分页接收一次画像修订

当同一条证据撤回会影响很多画像时，调用 `changes.NextPaged(ctx, client, url, subscription, maxChanges)`。处理和确认方式与 `Next` 相同。客户端与服务端分别限制整批条数。客户端只在确认发布序号、checkpoint、总数、偏移和别名严格递增后交付完整结果。它会在内存中拼接整批，设置上限时要考虑并发订阅数。超限、断线、撤权或取消后没有部分交付，可重新调用，从当前未确认批次的第一页开始。

原始请求使用 `action=page`。首页省略 `continue`，后续原样带回上一页的 `continue`，直到收到末页的 `receipt`。续页令牌不能确认消费。每页最多 256 条，编码超过 56 KiB 时将条数减半重试，单条仍超限则失败。空变更也可能是有效的末页。只有业务处理成功后才能提交回执。

同一订阅的各页与确认应发往同一技能实例。实例只保留页边界、令牌和确认所需的游标，每页重新检查授权与消费进度。上游继续发布不会把新版本拼入当前批次。推荐同一授权域内配合 `Feed.BindRecent` 使用，以免每页重复恢复画像。授权撤销和实例重启时不要依赖旧令牌。直接使用本地 `FeedReader.NextRange` 的调用方需要自行校验连续性，只有覆盖末尾的切片可以确认。

### 让另一个 Agent 离线接收、重放画像

提醒 Agent 需要在进程重启后继续处理撤回时，可在自己授权范围内的本地 KairosFlux 实例建立 `changes.Inbox`。为每个来源、租户和消费者分配独立的稳定订阅名。收件箱需要从发布序号 1 开始，保留完整历史。已有远端进度的订阅不能直接搭配空库，需恢复对应本地数据或使用新的订阅。

```go
box := changes.Inbox{Store: localDB, Subscription: "store/reminders"}
stored, err := box.Receive(ctx, client, agentURL, 20000)
if err != nil || stored == nil {
    return err // nil 表示这次没有新发布
}
advanced, err := stored.Ack(ctx)
if err != nil {
    return err
}
if !advanced {
    return errors.New("回执已失效，需重新读取订阅进度")
}
return nil
```

这里的确认表示“本地已接收”。业务处理进度需要单独保存。若约定完成业务后才确认，应把 Ack 移到业务事务提交后。

- `box.Head(ctx)` 返回本地已发布的最高序号，空库返回 0。按业务游标后一个序号开始，逐次调用 `box.Replay(ctx, seq, visit)`。断网时仍可使用。
- 回调按别名顺序接收变更。整次 Replay 成功后才提交业务结果与进度，失败则丢弃暂存。即使变更为空也推进业务进度。用订阅名与发布序号去重，checkpoint 用于追溯证据。
- 先写不可变块，再条件写入一份清单。相同序号重收时检查内容是否一致。传输页大小改变不影响本地分块。读取时核对清单版本、块摘要、顺序和数量。
- 变更内容分组暂存，清单保留每块一个摘要。需限制整批条数，预留本地 WAL、历史和未发布块的磁盘空间。保留 `kf:attribution-inbox:v1:` 键空间。远端撤权不会自动抹除本地已保存的数据，部署方需单独控制本地权限和保留期限。
