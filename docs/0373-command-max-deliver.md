# 0373 上调 command 消费者 MaxDeliver 以覆盖 PostgreSQL 停顿窗口

| 项目 | 内容 |
|---|---|
| 编号 | 0373 |
| 日期 | 2027-01-01 |
| 阶段 | 日常 |
| 状态 | 已完成 |
| 关联 | [command 设计](design/command.md) §13，[数据面共享契约](design/data-plane.md) §6.4，[NATS 消息规范](standards/messaging-nats.md) §9（MQ-49、MQ-50、MQ-53），[ADR-0041](adr/0041-idempotent-consumers.md)，[0243](0243-p2-stability-drills.md) |

## 一、计划

### 1.1 背景与目标

0243 A2 稳定性演练中发现，PostgreSQL 停顿约 17 秒时，command 服务的指令状态等消息会进入死信流。原因在于 `services/command/internal/service/consumers.go` 将四个消费者（`command-reply`、`command-delivery`、`command-status`、`command-timer`）的 `MaxDeliver` 设为 `5`，配合 MQ-49 默认指数退避（基础 1s、上限 5m、50%～100% 抖动），4 次退避间隔的最短累计窗口仅 7.5 秒、名义 15 秒，短于约 17 秒的 PostgreSQL 停顿。

目标是将 command 四个幂等消费者的 `MaxDeliver` 上调至 `8`，覆盖 17 秒以上停顿与常规主从切换，同时满足 MQ-49（不依赖 JetStream consumer 级 `BackOff`）、MQ-53 在途配额和原地无损升级要求。

### 1.2 范围

- 做：
  - 在 `services/command/internal/service/consumers.go` 引入 `consumerMaxDeliver = 8`，应用于全部 4 个消费者。
  - 在 `services/command/internal/service/consumers_test.go` 新增退避窗口与 MQ-53 在途核算测试 `TestConsumerRetryWindowCoversPGPause` 及旧版 durable 原地升级测试 `TestConsumerMaxDeliverInPlaceUpgrade`。
  - 同步更新 `docs/design/command.md`（§13）、`docs/design/data-plane.md`（§6.4）、`docs/standards/messaging-nats.md`（§9）与 `docs/open-issues.md`（移除 §1.1 对应条目）。
- 不做：
  - 不更改消费者幂等机制、退避策略（保留 MQ-49 默认客户端 NAK 指数退避）和流配置。
  - 不调整 `MaxAckPending` 或并发度。

### 1.3 方案要点

- **`MaxDeliver: 5 → 8`（`mq.DefaultMaxDeliver`，MQ-50）**：command 四个消费者均按 ADR-0041 实现幂等消费，按 MQ-49 默认退避（1s 起步、每次翻倍、上限 5m、50%～100% 抖动），8 次投递包含 7 段退避间隔，保证最短累计退避窗口为 63.5 秒、名义 127 秒，足以覆盖 17 秒停顿与常规主从切换。
- **在途与升级兼容性**：满足 MQ-53 在途核算（`4 副本 × (BatchSize 64 + Concurrency 8) = 288 < MaxAckPending 500 / 1000`）；`MaxDeliver` 属于 JetStream durable 可原地修改字段，通过 `CreateOrUpdateConsumer` 无损从 `5` 升级到 `8`，不中断消费也不丢失待投递消息；经核查 `natsinit` 与 `p3check` 均将四个消费者按存量 durable 处理，无冲突断言。
- **TLA+ 说明**：仅调整已有幂等消费者的最大投递次数字面常量与配套测试，未改变状态机、提交点或消息协议，不需要新建或修改 TLA+ 模型。

### 1.4 影响面

| 维度 | 影响 |
|---|---|
| 服务 | `command` 的四个消费者（`command-reply`、`command-delivery`、`command-status`、`command-timer`）在临时故障时最多投递 8 次（最短 63.5s、名义 127s）后才转入 DLQ |
| API / proto | 无 |
| 数据库 / 迁移 | 无 |
| 事件契约 | 无（不改变 subject、消息格式或消费语义；durable 启动时自动原地更新 `MaxDeliver`） |
| 配置 / 部署 | 无（无需人工重建 durable） |

### 1.5 风险与回滚

- **风险**：当永久性但未被归类为 `mq.Permanent` 的瞬态错误反复重试时，进入 DLQ 的耗时由约 15 秒延长至 63.5～127 秒；在途配额仍留有充足余量（288 < 500 / 1000）。
- **回滚**：将 `consumerMaxDeliver` 改回 `5` 并同步还原测试与文档即可原地回滚。

### 1.6 验证方式

- 修复前在 `MaxDeliver = 5` 上运行 `TestConsumerRetryWindowCoversPGPause` 与 `TestConsumerMaxDeliverInPlaceUpgrade`，确认因最短退避 7.5s < 60s 及 `MaxDeliver` 未大于 5 而失败。
- 修复后运行 `services/command/internal/service` 全部单测与 `services/data/internal/biz/dlq`（含 `TestReplayRegistryMatchesNATS` 核对消息规范登记表一致）。
- 完整 `make ci` 与全仓 `make test-integration` 在本批次最后一轮统一执行（`AGENTS.md` §2.4）。

## 二、实际改动

### 2.1 变更文件

| 类型 | 路径 | 说明 |
|---|---|---|
| 新增 | `docs/0373-command-max-deliver.md` | 本次改动记录 |
| 修改 | `services/command/internal/service/consumers.go` | 新增常量 `consumerMaxDeliver = 8`，替换四个消费者的 `MaxDeliver: 5` |
| 修改 | `services/command/internal/service/consumers_test.go` | 新增 `TestConsumerRetryWindowCoversPGPause`（覆盖 MQ-49、60s 下限与 MQ-53）及 `TestConsumerMaxDeliverInPlaceUpgrade`（验证旧 durable 从 5 原地升级至 8 并消费既有消息；按独立审查建议补充 `defer cancel()`） |
| 修改 | `docs/design/command.md` | §13 更新 PostgreSQL 不可用行，说明 `MaxDeliver` 为 8、最短 63.5 秒 / 名义 127 秒退避覆盖 17 秒停顿与常规主从切换 |
| 修改 | `docs/design/data-plane.md` | §6.4 将 command 四个消费者的 `MaxDeliver` 从 5 更新为 8 |
| 修改 | `docs/standards/messaging-nats.md` | §9 消费者登记表将 command 四个消费者的 `MaxDeliver` 从 5 更新为 8 |
| 修改 | `docs/open-issues.md` | 从 §1.1 移除已解决的 PostgreSQL 停顿 17 秒指令消息进死信条目 |

### 2.2 与计划的偏差

在集成合入阶段采纳第 1 轮独立审查的非阻断建议，在 `services/command/internal/service/consumers_test.go` 的 `TestConsumerMaxDeliverInPlaceUpgrade` 中紧随 `context.WithCancel` 补充 `defer cancel()`，避免早退断言失败时泄露上下文。

### 2.3 验证结果

- **修复前复现失败**（`AGENTS.md` §2.6）：在原 `MaxDeliver: 5` 上运行 `(cd services/command && go test -v -race -count=1 -run 'TestConsumerRetryWindowCoversPGPause|TestConsumerMaxDeliverInPlaceUpgrade' ./internal/service)` 均失败（`command-reply` 报 `"7.5s" is not greater than or equal to "1m0s"`，原地升级报 `"5" is not greater than "5"`）。
- **独立审查**：由未参与实现的审查代理完成第 1 轮独立审查，结论 **APPROVED（0 阻断项）**。独立核算 `pkg/mq/errors.go` 退避下限 63.5s / 名义 127s 与 MQ-53 余量，确认 `natsinit` / `p3check` 兼容原地升级，跑通 `services/command/...`、`services/data/internal/biz/dlq/...`、`golangci-lint`、`testcheck`、`archcheck`、`make docs-lint`、`make tla SPEC=messaging`（21/21 配置）。
- **集成工作树定向验证**（含 `defer cancel()` 清理项后）：
  - `(cd services/command && go test -v -race -count=1 -run 'TestConsumerRetryWindowCoversPGPause|TestConsumerMaxDeliverInPlaceUpgrade' ./internal/service)`：PASS（`TestConsumerRetryWindowCoversPGPause` 0.00s、`TestConsumerMaxDeliverInPlaceUpgrade` 0.17s）。
  - `(cd services/command && go test -race -count=1 ./internal/service)`：PASS（15.434s）。
  - `(cd services/data && go test -race -count=1 ./internal/biz/dlq)`：PASS（1.028s，`TestReplayRegistryMatchesNATS` 确认文档登记表与代码一致）。
  - 提交钩子（`gofumpt`、`lint-staged`、`gitleaks`、`change-record`、`tla-staged`、`commit-message`）全部通过。

### 2.4 遗留问题与后续事项

本次属于多修复批次的中间提交，按 `AGENTS.md` §2.4 约定，完整无分片 `make test-integration` 与完整 `make ci` 留待本批次所有修复合入后的最后一轮统一执行。
