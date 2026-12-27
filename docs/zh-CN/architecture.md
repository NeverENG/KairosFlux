# 架构与实现现状

[English](../en/architecture.md) · [文档索引](README.md)

```text
QuantScore (Python, 分析/推荐) ─┐
                               ├─ 行情、研究提议、证据、状态 ─▶ KairosFlux
QuantBrew (Rust, 回测/持仓) ────┘                             │
                                        Kair 网络入口 / Go 嵌入式 Engine
                                                │
                                        WAL → MemTable → SSTable (LSM)
```

此图描述职责，不表示 Python/Rust 所有研究对象都已有专用网络接口。数据库负责保存和查询；何时调用模型、回测或交易由数据库外部决定。

## 当前入口

- `cmd/kairosflux-server` 构造 `service.Node`：加载 `contracts/*.schema.json`，接上 v1/v2 Kair 处理器、采集过滤器和配置门控能力。`service.KVServer` 在 standalone 模式经 WAL 持久化写入，存储层负责 MemTable、SSTable、范围扫描与压缩。
- 仓库根的 Go `Engine` 提供 `NewEmbedded`、`Open`、`Serve`；嵌入式形态不开放网络，仅支持 standalone。它与生产 `Node` 共用存储及核心路由，但**不自动加载** `contracts/` 校验文件；使用者不能把两种启动形态的输入校验误认为完全相同。
- `client/python/bandb_client.py` 可通过 Kair 写行情和执行部分 v2 操作。AI Context/Proposal 的 Go API 见 `kairosflux.go`；Python 侧不应凭此假设已有同名高级调用。

## 单机版本写入与恢复

直接连接单机 `KVServer` 的 `TemporalStore` 把一条版本记录和对应的 `:current` 指针连续追加到 WAL，共用一次同步。同步成功后按版本、指针的顺序更新内存，期间排除 checkpoint。两条记录沿用旧格式，按物理键与其他写入排队。Raft 和自定义存储适配器仍走原来的两次写入。

若进程在确认前退出，日志尾部可能只剩完整版本和半条指针。恢复时丢弃残缺尾部，旧指针继续生效。读取已发布版本应使用 `CurrentVersion`，它会检查版本及摘要。原始版本查询可能看到尚未发布的记录。写入结果不明确时先核验当前序号与内容再决定是否重试。该机制只保证发布顺序，无法提供任意两键事务的回滚或检测所有磁盘损坏。

## 可选与待移除能力

`raft/` 和 `cluster/` 提供可选分布式路径；当前服务端 `SCAN` 只扫描本地，不做跨分片 scatter-gather，不能把它当成完整的分布式时间范围查询。

Job 调度/执行及其 CLI 已移除；`cmd/kairosflux-import-registry` 保留 QuantBrew 实验记录的版本化导入，以供 AI 数据平面查询。内置文件/ClickHouse 投递及投递触发的 SSTable 回收已移除；数据库只保存和查询记录。

[模块地图与阅读路线](modules.md) · [数据和查询边界](data-model.md) · [运行与备份](operations.md)
