# 0207 集成测试等待 NATS 就绪后再连接

| 项目 | 内容 |
|---|---|
| 编号 | 0207 |
| 日期 | 2026-12-26 |
| 阶段 | P2 |
| 状态 | 已完成 |
| 关联 | [0206](0206-keep-secret-on-review.md)、[P2 阶段验收](0184-p2-acceptance.md) 步骤 1 |

## 一、计划

### 1.1 背景与目标

connector 的集成测试连续执行 5 次，其中 2 次失败。留有完整日志的一次为 `TestReaperRegistry/standalone` 报 `mq: 连接 NATS: EOF`，发生在 NATS 容器被判为就绪之后。

testcontainers 的 NATS 模块默认等待 4222 端口可连接。`nats:2.15.2` 镜像不含 shell，testcontainers 无法在容器内检查端口，只能检查宿主端口。宿主端口由 Docker 转发，NATS 开始监听之前就能建立 TCP 连接，随后被关闭，客户端收到 EOF。全部使用该模块默认等待方式的测试都有同样的问题。

同一轮完整集成测试中，`TestDurableSync` 也失败过一次：它的 30 秒时限从启动 NATS 与 Valkey 容器之前开始计时，机器繁忙时容器启动占去大部分时间，留给对账的时间不足。

目标：测试只在 NATS 完成启动后开始连接，断言的时限不包含容器启动时间。

### 1.2 范围

- 做：在 `pkg/testutil` 提供统一的就绪条件，用于全部通过该模块启动 NATS 的测试；`TestDurableSync` 在容器启动后开始计时。
- 不做：修改生产代码的连接方式；修改 `test/chaos/natscluster`（使用带 shell 的 `-alpine` 镜像，容器内检查有效）与已按日志等待的 push 测试。

### 1.3 方案要点

`testutil.NATSReady` 同时等待 NATS 输出 `Server is ready` 与宿主端口可连接。NATS 在开始接受客户端连接后才输出这条日志。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 / API / 数据库 / 事件契约 / 配置 | 无，只改测试 |

### 1.5 风险与回滚

NATS 升级后若改变日志文字，测试会在等待超时后明确失败。回滚本提交即可。

### 1.6 验证方式

- connector 集成测试连续执行 10 次全部通过。
- 执行其余被修改的集成测试。
- `make ci`。

## 二、实际改动

### 2.1 变更文件清单

**新增**

- `pkg/testutil/nats.go`：`NATSReady`。

**修改**

- 改用 `NATSReady` 的测试：`pkg/mq`、`pkg/testutil/mqtest`、`services/{connector,data,device,iam,pki,product}/server`、`services/connector/internal/data/registry`、`services/scheduler/testutil`、`test/integration/{apigw,device,iam,product}`、`test/load/command`、`test/spike/mqtt`。
- `services/connector/internal/data/tenants/source_integration_test.go`：`TestDurableSync` 在容器启动后开始计时。

### 2.2 与计划的偏差

无。

### 2.3 验证结果

- connector 集成测试连续执行 10 次全部通过（修改前 5 次中 2 次失败）。
- 逐模块执行完整的集成测试，217 个包全部通过。
- `make ci` 通过。首次执行时本机同时运行其他集成测试，apigw 的 `TestIdempotencyOutcomes/截止时间到` 在 300 ms 时限内未发出请求而失败；单独重跑通过。

### 2.4 遗留问题与后续事项

无。
