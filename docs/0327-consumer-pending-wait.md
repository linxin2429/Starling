# 0327 等待 JetStream 待投递计数后再断言

| 项目 | 内容 |
|---|---|
| 编号 | 0327 |
| 日期 | 2026-12-30 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [测试规范](standards/testing.md) TEST-03，[0326](0326-subscription-pull-race.md) |

## 一、计划

### 1.1 背景与目标

0326 合入后，`main` 的 CI 在 `TestP3Activation` 失败，发布消息后读到的 `NumPending` 是 0，期望为 1。NATS 服务端先回复发布确认，再由 `signalConsumersLoop` 协程更新已有消费者的待投递数，因此收到确认后立即查询可能读到旧值。消费者晚于消息创建时，计数在创建时算出，不受影响。

目标是让这一类断言等待计数到位，同时继续核对没有多出的消息。

### 1.2 范围

- 做：核对已有消费者待投递数为非零定值的用例。
- 不做：期望为 0 的断言，以及本来就在轮询的断言。

### 1.3 方案要点

在 `pkg/testutil/mqtest` 增加 `WaitPending`。它每 5 ms 查询一次，达到期望值后返回消费者信息，超过期望值立即失败，5 秒未达到也失败。原来的断言要求恰好相等，改用它之后要求不变。

### 1.4 影响面

只影响测试。

### 1.5 风险与回滚

撤回本提交即可恢复。

### 1.6 验证方式

用一份临时修改的 NATS 服务端把计数更新推迟 50 ms，对照修改前后的用例，并用它运行全部使用内嵌 NATS 的单元测试，查找其余同类断言。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 修改 | `pkg/testutil/mqtest/mqtest.go` | 新增 `WaitPending` |
| 修改 | `apps/iotctl/internal/natsinit/activation_test.go` | 改用 `WaitPending` |
| 修改 | `pkg/mq/jetstream_integration_test.go`、`pkg/mq/pause_test.go` | 同上 |
| 修改 | `services/processor/server/` 的 7 个集成测试文件，`services/processor/internal/data/ingest_cluster_integration_test.go` | 同上 |
| 修改 | `services/command/server/consumer_replay_integration_test.go`、`test/load/pipeline/outage_integration_test.go` | 同上 |
| 修改 | `.claude/rules/tests.md` | 在「计数可能晚于调用返回」一条中写明使用 `WaitPending` |

### 2.2 与计划的偏差

无。

### 2.3 验证结果

| 计数更新推迟 50 ms | 修改前 | 修改后 |
|---|---|---|
| `TestP3Activation` | 3 次全部失败，与 CI 现象相同 | 3 次全部通过 |
| `TestConsumerPause`、`TestConsumerPauseExit` | 3 次全部失败 | 3 次全部通过 |

使用内嵌 NATS 的 21 个包在同样条件下全部通过。

改到的集成用例和完整 `make ci` 通过，全仓集成测试由 GitHub CI 执行。

### 2.4 遗留问题与后续事项

无。
