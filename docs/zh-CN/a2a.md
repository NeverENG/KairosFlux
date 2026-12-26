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
