# 0326 修复托管订阅连续拉取被误判为重复

| 项目 | 内容 |
|---|---|
| 编号 | 0326 |
| 日期 | 2026-12-30 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [规则数据转发与托管订阅](design/rule-sink.md) 第 10.3 节，[connector 设计](design/connector.md)，TEST-03 |

## 一、计划

### 1.1 背景与目标

合并 0321、0322 后，`main` 的两次 GitHub CI 各有一个用例失败，另一次运行中都通过，与升级的内容无关。

| 用例 | 现象 | 原因 |
|---|---|---|
| rule `TestWebSocketOperations` | 等不到第二次长拉取注册的定时器 | 产品缺陷，见 1.3 节 |
| connector `TestDomainRedeliveryAndReplay` | `registry: 租约写入: i/o timeout` | 用例沿用 250 ms 的生产时限，Valkey 每次写入都等刷盘，CI 机器停顿超过时限 |

目标是修复拉取缺陷，并消除 connector 用例对机器速度的依赖。

### 1.2 范围

- 做：WebSocket 会话归还拉取名额的时机、回归测试、connector 节点集成测试的 Valkey 时限。
- 不做：生产环境的 `registry.op_timeout`，托管订阅的接口与错误码。

### 1.3 方案要点

会话用 `pulling` 标记保证同时只有一个未完成的 pull。写循环在 `Write` 返回后才清除标记，而客户端可能在此之前就读到响应并发出下一次 pull，读循环便以 `CONFLICT` 拒绝它。遵守协议的客户端也会偶发收到这个错误。

```mermaid
sequenceDiagram
  participant C as 客户端
  participant R as 读循环
  participant W as 写循环
  W->>C: 写出 pull 响应
  C->>R: 下一次 pull
  R-->>C: CONFLICT（标记尚未清除）
  W->>W: 清除标记
```

改为在通过授权复核之后、调用 `Write` 之前清除标记。帧数和字节数仍在写完后释放，待写总量上限不变。提前清除后，不等响应就发 pull 的客户端最多多占一个待写帧，仍受每会话 2 MiB 和 4 帧的上限约束。

connector 的节点集成测试把 `registry.op_timeout` 和 Valkey 读写超时设为配置允许的上限 1 秒。这些用例期望写入成功，不验证超时。

本次没有改变设计中的状态和性质，只修正实现中两步的先后，不新增 TLA+ 模型。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | rule-eval 的托管订阅 WebSocket |
| API / proto | 契约不变，连续拉取不再偶发返回 `CONFLICT` |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无 |
| 配置 / 部署 | 无 |

### 1.5 风险与回滚

撤回本提交即可恢复，没有数据影响。

### 1.6 验证方式

用临时插入的等待重现两个失败，修复后在同样条件下通过，再执行完整 `make ci`。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `services/rule/internal/service/subscription/socket.go` | 写出响应前归还拉取名额 |
| 修改 | `services/rule/internal/service/subscription/websocket_test.go` | 新增 `TestSocketAcceptsPullAfterResponse` |
| 修改 | `services/connector/server/node_integration_test.go` | 放宽 Valkey 时限 |
| 修改 | `docs/design/rule-sink.md`、`CHANGELOG.md` | 写明归还名额的时机，登记修复 |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

| 条件 | 修复前 | 修复后 |
|---|---|---|
| 写出与释放之间等待 50 ms，运行 `TestWebSocketOperations` | 3 次全部失败，与 CI 现象相同 | 5 次全部通过 |
| `TestSocketAcceptsPullAfterResponse`，停在写出之后、释放之前 | 2 次全部失败，第二次 pull 得到 `CONFLICT` | 20 次全部通过 |
| 续租前用 `CLIENT PAUSE 400` 暂停 Valkey，运行 `TestDomainRedeliveryAndReplay` | 失败，`租约写入: i/o timeout` | 通过 |

connector `server` 与 rule `internal/service` 的集成测试通过，完整 `make ci` 通过。全仓集成测试由 GitHub CI 执行。

没有运行全栈 `smoke` 场景，它不包含托管订阅。

### 2.4 遗留问题与后续事项

无。
